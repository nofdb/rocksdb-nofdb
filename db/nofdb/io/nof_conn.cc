#include "nof_conn.h"
#include "nof_initiator.h"
#include "db/nofdb/nofdb_config_default.h"

#include <chrono>
#include <string>

#ifdef NOFDB_ENABLE_DIAGNOSTICS
#include "db/nofdb/utils/nofdb_diagnostics.h"

using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordCounter;
using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordStageForRequest;
#endif

static bool nvme_probe_cb(void* arg, spdk_nvme_transport_id const* trid, 
                          spdk_nvme_ctrlr_opts* opts);
static void nvme_attach_cb(void* arg, spdk_nvme_transport_id const* trid,
                           spdk_nvme_ctrlr* ctrlr, spdk_nvme_ctrlr_opts const* opts);
static void nvme_io_complete(void* arg, spdk_nvme_cpl const* cpl);
static void nvme_polling_qpair_disconnected_cb(spdk_nvme_qpair* qpair, void* arg);

static void send_failed(NoFSubOp* subop, bool resubmit, bool eio=false)
{
  NoFSubOpRetCode status;
  if (subop->retry_policy_ == NoFSubOpRetryPolicy::NoRetry) {
    resubmit = false;
  }
  if (!resubmit) {
    status = NoFSubOpRetCode::InternalError;
  } else {
    status = NoFSubOpRetCode::QPairFailed;
  }
  if (eio) {
    status = NoFSubOpRetCode::IOError;
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("replica_error_count");
#endif
  std::cerr << "send to node " << static_cast<unsigned int>(subop->node_id_) << " failed with status: " << to_string(status) << std::endl;
  subop->cb(status); // finish (failed)
  return ;
}

NoFConn* NoFConnManager::get_connect(node_id_t node_id)
{
  if (node_id >= nof_conn_vec_.size()) {
    nof_conn_vec_.resize(node_id+1, nullptr);
  }
  NoFConn* conn = nof_conn_vec_[node_id];
  if (nullptr == conn) {
    conn = new NoFConn(node_id);
    conn->traffic_class_ = traffic_class_;
    conn->transport_tos_set_ = transport_tos_set_;
    conn->transport_tos_ = transport_tos_;
    nof_conn_vec_[node_id] = conn;
  }
  return conn;
}

void NoFConnManager::poll_ctrlr() // heart beat: poll admin
{
  auto new_time = std::chrono::steady_clock::now();
  auto duration = new_time - last_poll_ctrlr_time_;
  auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(duration); // ms
  if (duration_ms.count() < 100) return ; // called every 100 ms
  last_poll_ctrlr_time_ = new_time;

  for (auto conn: nof_conn_vec_) {
    if (nullptr != conn && conn->is_connected()) {
      int rc = spdk_nvme_ctrlr_process_admin_completions(conn->ctrlr_);
      if (-ENXIO == rc) {
        std::cerr << "poll ctrlr for node " << static_cast<unsigned int>(conn->node_id_) << " failed with -ENXIO " << std::endl;
        connection_set_failed(conn);
      } else if (rc < 0) {
        std::cerr << "poll ctrlr for node " << static_cast<unsigned int>(conn->node_id_) << " failed with unkown err rc " << rc << std::endl;
      } 
    }
  }
  return ;
}

void NoFConnManager::poll_probe_async()
{
  if (proceeding_conns_.empty()) return ;
  for (auto iter = proceeding_conns_.begin(); iter != proceeding_conns_.end(); ){
    assert(*iter < nof_conn_vec_.size());
    NoFConn* conn = nof_conn_vec_[*iter];
    assert(conn);
    if (0 == spdk_nvme_probe_poll_async(conn->probe_ctx_)) {
      if(!conn->ctrlr_) {
        conn->set_error();
        std::cerr << "node " << static_cast<unsigned int>(conn->node_id_) << " connect failed" << std::endl;
      } else {
        attach_controller(conn);
        if (!conn->is_connected()) {
          conn->set_error();
          std::cerr << "node " << static_cast<unsigned int>(conn->node_id_) << " connect failed" << std::endl;
        }
      }
      conn->probe_ctx_ = nullptr;
      iter = proceeding_conns_.erase(iter);
    } else {
      ++iter;
    }
  }
  return ;
}

uint32_t NoFConnManager::process_io_completion(uint32_t max_num_per_qpair)
{
  uint32_t processed_num = 0;
  uint32_t complete_num = 0;
  uint32_t poll_count = alive_connection_count_ / 32 + 1;
  for (uint32_t i = 0; i < poll_count; ++i) {
    int64_t rc = spdk_nvme_poll_group_process_completions(poll_group_, max_num_per_qpair, nvme_polling_qpair_disconnected_cb);
    if (rc < 0) {
      std::cerr << "failed polling poll group with rc " << rc << std::endl;
    } else {
      processed_num += rc;
      if (rc > 0) {
        ++complete_num;
      }
    }
    if (!failed_qpairs_.empty()) { // release here
      std::cerr << "found " << failed_qpairs_.size() << " qpairs failed, will detach" << std::endl;
      for (auto qpair : failed_qpairs_) {
        connection_set_failed(qpair);
      }
    }
  }
  return processed_num;
}

/**
 * @brief Handles cleanup operations for a failed connection
 * 
 * Performs cleanup steps when a connection failure is detected:
 * 1. Removes the connection from its associated group
 * 2. Releases allocated queues and controller resources
 * 3. Frees block I/O resources associated with the connection
 * 
 * @param conn Pointer to the failed L1CacheNoFConn object
 * 
 * @note This function should only be called after confirming connection failure
 * @warning The connection object becomes invalid after this call
 */
void NoFConnManager::connection_set_failed(NoFConn* conn) {
  std::cerr << "connection for node " << static_cast<unsigned int>(conn->node_id_) << " set failed, will remove from poll group and disconnect" << std::endl;
  if (!conn->is_connected()) return ;
  conn->set_error();
  for (auto qpair : conn->qpairs_) {
    spdk_nvme_ctrlr_disconnect_io_qpair(qpair);
    int rc = spdk_nvme_poll_group_remove(poll_group_, qpair);
    if (rc) {
      std::cerr << "failed to remove qpair from poll group, node " << static_cast<unsigned int>(conn->node_id_)
                << "qpair " << reinterpret_cast<uintptr_t>(qpair) << " rc " << rc << std::endl;
    }
  }
  return ;
}

void NoFConnManager::connection_set_failed(spdk_nvme_qpair const* qpair) 
{
  for (auto conn : nof_conn_vec_) {
    if (nullptr == conn || !conn->is_connected()) continue;
    auto iter = std::find(conn->qpairs_.begin(), conn->qpairs_.end(), qpair);
    if (iter != conn->qpairs_.end()) {
      connection_set_failed(conn);
      break;
    }
  }
  return ;
}

void NoFConnManager::disconnect(node_id_t node_id)
{
  NoFConn* conn = get_connect(node_id);
  if (conn->is_connected()) {
    connection_set_failed(conn);
  } else if (conn->is_connecting()) {
    std::cerr << "warining, disconnct node " << node_id << " when connecting " << std::endl;
  }
  return ;
}

void NoFConnManager::attach_controller(NoFConn* conn)
{
  conn->ns_ = spdk_nvme_ctrlr_get_ns(conn->ctrlr_, 1);
  if (nullptr == conn->ns_) {
    std::cerr << "failed to get ns for node " << static_cast<unsigned int>(conn->node_id_) << std::endl;
    spdk_nvme_detach(conn->ctrlr_);
    conn->ctrlr_ = nullptr;
    return ;
  }
  conn->ns_size_       = spdk_nvme_ns_get_size(conn->ns_);
  conn->ns_block_num_  = spdk_nvme_ns_get_num_sectors(conn->ns_);
  conn->ns_block_size_ = spdk_nvme_ns_get_sector_size(conn->ns_);
  conn->max_xfer_size_ = spdk_nvme_ctrlr_get_max_xfer_size(conn->ctrlr_);

  // connect success
  conn->set_connected();
  conn->num_qpair_ = 0;
}

int NoFConnManager::connect(node_id_t node_id, spdk_nvme_transport_id const& trid, bool is_init)
{
  NoFConn* conn = get_connect(node_id); // check if the connection exists

  const bool is_duplicate = (0 == spdk_nvme_transport_id_compare(&trid, &conn->trid_));
  const auto& old_trid = conn->trid_;
  auto log_mismatch = [&]() {
    std::cerr << "node " << node_id << " old trid " << old_trid.traddr << " new trid " << trid.traddr
              << " old subnqn " << old_trid.subnqn << " new subnqn " << trid.subnqn
              << ", connecting not match\n";
  };

  if (conn->is_connected() || conn->is_connecting()) {
    if (!is_duplicate) { // mismatch
      log_mismatch(); 
      return -1;
    } 
    return 0; // already exists
  } 

  if (conn->ctrlr_ != nullptr) {
    if (!is_duplicate) { // mismatch
      log_mismatch();
      return -1;
    }
    reconnect(conn);
  } else {
    int rc = -1;
    conn->set_connecting();
    conn->trid_ = trid;
    conn->traffic_class_ = traffic_class_;
    conn->transport_tos_set_ = transport_tos_set_;
    conn->transport_tos_ = transport_tos_;
    if (is_init) {
      std::cerr << "NoFConnManager sync probe begin: node "
                << static_cast<unsigned int>(node_id)
                << " traffic_class=" << NoFTrafficClassName(traffic_class_)
                << " trtype=" << conn->trid_.trstring
                << " traddr=" << conn->trid_.traddr
                << " trsvcid=" << conn->trid_.trsvcid
                << " subnqn=" << conn->trid_.subnqn
                << " transport_tos_set=" << (conn->transport_tos_set_ ? 1 : 0)
                << " transport_tos="
                << static_cast<unsigned int>(conn->transport_tos_)
                << std::endl;
      rc = spdk_nvme_probe(&conn->trid_, conn, nvme_probe_cb, nvme_attach_cb, nullptr);
      std::cerr << "NoFConnManager sync probe done: node "
                << static_cast<unsigned int>(node_id)
                << " rc=" << rc << " ctrlr=" << conn->ctrlr_ << std::endl;
      if (rc != 0) {
        std::cerr << "spdk nvme probe error when initializing: probe failed, node " << node_id << ", rc " << rc << std::endl;
        return rc;
      }
      if (conn->ctrlr_ == nullptr) {
        std::cerr << "spdk nvme probe error when initializing: no ctrlr, node " << node_id << std::endl;
        return -1;
      }
      attach_controller(conn);
      if (!conn->is_connected()) {
        conn->set_error();
        std::cerr << "node " << node_id << " connect failed" << std::endl;
      }
    } else {
      conn->probe_ctx_ = spdk_nvme_probe_async(&conn->trid_, conn,
                                               nvme_probe_cb,
                                               nvme_attach_cb, nullptr);
      if (nullptr == conn->probe_ctx_) {
        std::cerr << "cannot create nvme probe ctx for node " << node_id << std::endl;
        conn->set_error();
        return -1;
      }
      proceeding_conns_.push_back(node_id);
    }
  }
  return 0;
}

void NoFConnManager::reconnect(NoFConn* conn)
{
  if (0 != spdk_nvme_ctrlr_reset(conn->ctrlr_)) {
    std::cerr << "reconnect: reset failed, node " << static_cast<unsigned int>(conn->node_id_) << " ctrlr" << reinterpret_cast<uintptr_t>(conn->ctrlr_) << std::endl;
    return ;
  }
  int rc = 0;
  for (uint16_t i = 0; i < conn->num_qpair_; ++i) {
    rc = spdk_nvme_poll_group_add(poll_group_, conn->qpairs_[i]);
    if (0 != rc) {
      std::cerr << "failed to add qpair to poll group for node " << static_cast<unsigned int>(conn->node_id_) << std::endl;
      for (uint16_t j = 0; j < i; ++j) {
        rc = spdk_nvme_poll_group_remove(poll_group_, conn->qpairs_[j]);
        if (0 != rc) {
          std::cerr << "failed to remove qpair from group, rc " << rc <<", current pq " << j << std::endl;
        }
      }
      return ;
    }
  }
  // reconnect io qpair
  for (uint16_t i = 0; i < conn->num_qpair_; ++ i) {
    rc = spdk_nvme_ctrlr_reconnect_io_qpair(conn->qpairs_[i]);
    if (0 != rc && -EISCONN != rc) {
      std::cerr << "failed to connect qpair for node " << static_cast<unsigned int>(conn->node_id_) << std::endl;
      for (int j = 0; j < i; ++j) {
        spdk_nvme_ctrlr_disconnect_io_qpair(conn->qpairs_[j]);
      }
      for (auto qpair : conn->qpairs_) {
        rc = spdk_nvme_poll_group_remove(poll_group_, qpair);
        if (0 != rc) {
          std::cerr << "failed to remove qpair from group, rc " << rc << std::endl;
        }
      }
      return ;
    }
  }
  // get ns
  conn->ns_ = spdk_nvme_ctrlr_get_ns(conn->ctrlr_, 1);
  if (nullptr == conn->ns_) {
    std::cerr << "failed to get namespace " << std::endl;
    for (auto qpair : conn->qpairs_) {
      spdk_nvme_ctrlr_disconnect_io_qpair(qpair);
      rc = spdk_nvme_poll_group_remove(poll_group_, qpair);
      if (0 != rc) {
        std::cerr << "failed to remove qpair from group, rc " << rc << std::endl;
      }
    }
    return ;
  }
  // reconnect sucess
  conn->set_connected();
  return ;
}

int NoFConnManager::init(node_id_t whoami)
{
  whoami_ = whoami;
  last_poll_ctrlr_time_ = std::chrono::steady_clock::now();
  poll_group_ = spdk_nvme_poll_group_create(this, nullptr);
  if (nullptr == poll_group_) {
    std::cerr << "failed to alloc poll group" << std::endl;
    return -ENOMEM;
  }
  return 0;
}

void NoFConnManager::release_connection_for_shutdown(NoFConn* conn) {
  if (conn == nullptr) {
    return;
  }
  if (conn->is_connected()) {
    conn->set_error();
  } else if (conn->is_connecting()) {
    std::cerr << "shutdown when connecting node "
              << static_cast<unsigned int>(conn->node_id_) << std::endl;
  }

  for (auto qpair : conn->qpairs_) {
    if (qpair == nullptr) {
      continue;
    }
    if (poll_group_ != nullptr) {
      int rc = spdk_nvme_poll_group_remove(poll_group_, qpair);
      if (rc != 0) {
        std::cerr << "shutdown failed to remove qpair from poll group, node "
                  << static_cast<unsigned int>(conn->node_id_) << ", rc "
                  << rc << std::endl;
      }
    }
    spdk_nvme_ctrlr_disconnect_io_qpair(qpair);
    int rc = spdk_nvme_ctrlr_free_io_qpair(qpair);
    if (rc != 0) {
      std::cerr << "shutdown failed to free qpair, node "
                << static_cast<unsigned int>(conn->node_id_) << ", rc "
                << rc << std::endl;
    }
  }
  conn->qpairs_.clear();
  conn->num_qpair_ = 0;
  conn->qpair_cur_ = 0;
  conn->ns_ = nullptr;

  if (conn->ctrlr_ != nullptr) {
    int rc = spdk_nvme_detach(conn->ctrlr_);
    if (rc != 0) {
      std::cerr << "shutdown failed to detach ctrlr, node "
                << static_cast<unsigned int>(conn->node_id_) << ", rc "
                << rc << std::endl;
    }
    conn->ctrlr_ = nullptr;
  }
  conn->probe_ctx_ = nullptr;
  conn->set_error();
}

void NoFConnManager::shutdown()
{
  for (auto conn : nof_conn_vec_) {
    if (nullptr == conn) {
      continue;
    }
    release_connection_for_shutdown(conn);
    delete conn;
  }
  nof_conn_vec_.clear();
  proceeding_conns_.clear();
  failed_qpairs_.clear();
  if (poll_group_ != nullptr) {
    assert(0 == spdk_nvme_poll_group_destroy(poll_group_));
    poll_group_ = nullptr;
  }
  return ;
}

int NoFConnManager::submit_io(NoFSubOp* subop, NoFConn* conn, spdk_nvme_qpair* local_qpair)
{
  int rc = 0;
  NoFOpBase* nof_op = subop->nof_op_;
  if (conn->is_connected()) {
    if (local_qpair == nullptr) {
      std::cerr << "NoF submit requires a prepared local RTC qpair, node "
                << static_cast<unsigned int>(conn->node_id_) << std::endl;
      send_failed(subop, false);
      return 0;
    }
    spdk_nvme_qpair* qpair = local_qpair;
    uint64_t offset = nof_op->get_offset();
    uint32_t len = nof_op->get_len();
    uint32_t block_size = conn->ns_block_size_;
    if (block_size == 0 || offset % block_size != 0 || len % block_size != 0) {
      std::cerr << "node " << static_cast<unsigned int>(conn->node_id_)
                << " io submit alignment failed, offset " << offset
                << ", len " << len
                << ", block_size " << block_size << std::endl;
      send_failed(subop, false);
      return 0;
    }
    uint64_t start_lba = offset / block_size;
    uint32_t lba_count = len / block_size;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    subop->submit_time_ = std::chrono::steady_clock::now();
    subop->submit_count_++;
#endif
    subop->MarkLatencySubmitted();
    if (NoFOpCode::Read == nof_op->get_op_code()) {
      rc = spdk_nvme_ns_cmd_read(conn->ns_, qpair, nof_op->get_buffer(),
                                 start_lba, lba_count, nvme_io_complete, subop, 0);
    } else {
      rc = spdk_nvme_ns_cmd_write(conn->ns_, qpair, nof_op->get_buffer(),
                                  start_lba, lba_count, nvme_io_complete, subop, 0);
    }
    if (0 == rc) {
      return 0; // submit suceess
    } else {
      std::cerr << "node " << static_cast<unsigned int>(conn->node_id_) << " io submit spdk failed, rc " << rc << std::endl;
      std::cerr << "conn->ns_: " << conn->ns_ << ", qpair: " << qpair << ", buffer: " << nof_op->get_buffer() 
                << ", start_lba: " << start_lba << ", lba_count: " << lba_count << std::endl;
      std::cerr << "ns is active? " << spdk_nvme_ns_is_active(conn->ns_) << std::endl;
      std::cerr << "ctrlr is failed? " << spdk_nvme_ctrlr_is_failed(spdk_nvme_ns_get_ctrlr(conn->ns_)) << std::endl;
    }
  } else {
    std::cerr << "connection is failed or not connected to node " << static_cast<unsigned int>(conn->node_id_) << std::endl;
  }
  if (rc) {
    
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("replica_submit_error_count");
#endif
  send_failed(subop, true); // resubmit
  return 0;
}

bool nvme_probe_cb(void* arg, spdk_nvme_transport_id const* trid, spdk_nvme_ctrlr_opts* opts)
{
  // std::cout << "probe nvme with traddr " << trid->traddr << " subnqn " << trid->subnqn << std::endl;
  NoFConn* conn = reinterpret_cast<NoFConn*>(arg);
  if (conn != nullptr && conn->transport_tos_set_ &&
      trid != nullptr && trid->trtype != SPDK_NVME_TRANSPORT_PCIE) {
    opts->transport_tos = conn->transport_tos_;
  }
  return true;
}

void nvme_attach_cb(void* arg, spdk_nvme_transport_id const* trid,
                    spdk_nvme_ctrlr* ctrlr, spdk_nvme_ctrlr_opts const* opts)
{
  assert(ctrlr);
  NoFConn* conn = reinterpret_cast<NoFConn*>(arg);
  conn->ctrlr_ = ctrlr;
  return ;
}

void nvme_io_complete(void* arg, spdk_nvme_cpl const* cpl)
{
  auto subop = reinterpret_cast<NoFSubOp*>(arg);
  if (subop == nullptr || subop->is_finished() || subop->nof_op_ == nullptr) {
    return;
  }
  if (spdk_nvme_cpl_is_error(cpl)) {
    std::cerr << "nvme io failed with sct " << cpl->status.sct << " sc " << cpl->status.sc << std::endl;
    if (SPDK_NVME_SCT_GENERIC == cpl->status.sct && 
        (SPDK_NVME_SC_ABORTED_SQ_DELETION == cpl->status.sc
          || SPDK_NVME_SC_INVALID_NAMESPACE_OR_FORMAT == cpl->status.sc)) { // Retriable Error
      send_failed(subop, true);
    } else if (SPDK_NVME_SCT_GENERIC == cpl->status.sct && SPDK_NVME_SC_INTERNAL_DEVICE_ERROR == cpl->status.sc) {
      send_failed(subop, false, true);
    } else {
      send_failed(subop, false);
    }
  } else {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    if (subop->submit_count_ > 0) {
      auto elapsed = std::chrono::steady_clock::now() - subop->submit_time_;
      uint64_t elapsed_us = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
      auto trace_context = subop->nof_op_->get_trace_context();
      NoFDBDiagnosticsRecordStageForRequest(
          "nof_subop_us", elapsed_us, trace_context,
          "nofdb", static_cast<int64_t>(subop->node_id_));
      if (ROCKSDB_NAMESPACE::NoFDBDiagnosticsStageHistogramEnabled() ||
          trace_context.sampled) {
        NoFDBDiagnosticsRecordStageForRequest(
            "replica_" + std::to_string(static_cast<unsigned int>(subop->node_id_)) + "_subop_us",
            elapsed_us, trace_context, "nofdb",
            static_cast<int64_t>(subop->node_id_));
      }
    }
#endif
    subop->cb(NoFSubOpRetCode::Succeeded); // finish (succeed)
  }
  return ;
}

void nvme_polling_qpair_disconnected_cb(spdk_nvme_qpair* qpair, void* arg)
{
  auto manager = reinterpret_cast<NoFConnManager*>(arg);
  std::cerr << "qpair " << reinterpret_cast<uintptr_t>(qpair) << " disconnected when polling group" << std::endl;
  std::cerr << "qpair failure reason " << spdk_nvme_qpair_get_failure_reason(qpair) << std::endl;
  manager->mark_qpair_failed(qpair);
  return ;
}
