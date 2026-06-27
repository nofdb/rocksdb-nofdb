#include "nof_client.h"
#include "nof_initiator.h"
#include "nof_conn.h"
#include "db/nofdb/nofdb_config_default.h"

#include <algorithm>
#include <cerrno>
#include <memory>

#ifdef NOFDB_ENABLE_DIAGNOSTICS
#include "db/nofdb/utils/nofdb_diagnostics.h"

using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordCounter;
using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordStageForRequest;
#endif

static void
local_io_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg);

void NoFSubmitCheckOp::Reset(NoFOpCode op_code, uint64_t offset, uint32_t len,
                             void* buffer, NoFIOEngineSource source) {
  op_code_ = op_code;
  io_source_ = source;
  offset_ = offset;
  len_ = len;
  buffer_ = buffer;
  create_time_ = std::chrono::steady_clock::now();
  completion_time_ = {};
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  trace_context_ = ROCKSDB_NAMESPACE::NoFDBDiagnosticsCurrentRequestContext();
#endif
  subops_.clear();
  subop_num_ = 0;
  succeeded_nodes_ = 0;
  failed_nodes_ = 0;
  is_canceled_ = false;
  completed_ = false;
  timeout_reported_ = false;
  ack_ = NoFOpAck::Failed;
}

void NoFSubmitCheckOp::ResetSubOps(NoFClient* nof_client,
                                   const nof_id_vec& node_ids) {
  subops_.clear();
  for (node_id_t node_id : node_ids) {
    subops_.emplace_back(nof_client, node_id, this, true,
                         NoFSubOpRetryPolicy::NoRetry);
  }
  subop_num_ = subops_.size();
}

void NoFSubmitCheckOp::finish(NoFOpAck r) {
  if (completed_) {
    return;
  }
  NoFIOEngineRecordCompletion(io_source_, op_code_, len_, r);
  ack_ = r;
  completed_ = true;
  completion_time_ = std::chrono::steady_clock::now();
}

void NoFSubmitCheckOp::set_subops(nof_subop_vec&& subops) {
  subops_ = std::move(subops);
  subop_num_ = subops_.size();
}

NoFIOCompletionStatus NoFSubmitCheckOp::completion_status() const {
  if (!completed_) {
    return NoFIOCompletionStatus::InProgress;
  }
  switch (ack_) {
    case NoFOpAck::Succeeded:
      return NoFIOCompletionStatus::Succeeded;
    case NoFOpAck::Canceled:
      return NoFIOCompletionStatus::Canceled;
    case NoFOpAck::Failed:
    default:
      return NoFIOCompletionStatus::Failed;
  }
}

bool NoFSubmitCheckOp::FailIfTimedOut(double timeout_seconds) {
  if (completed_ || timeout_seconds <= 0) {
    return false;
  }
  const auto elapsed = std::chrono::steady_clock::now() - create_time_;
  const double elapsed_s = std::chrono::duration<double>(elapsed).count();
  if (elapsed_s < timeout_seconds) {
    return false;
  }
  if (!timeout_reported_) {
    std::cerr << "NoF local I/O op timed out after " << elapsed_s
              << "s, op=" << (op_code_ == NoFOpCode::Read ? "read" : "write")
              << ", source=" << NoFIOEngineSourceName(io_source_)
              << ", offset=" << offset_ << ", len=" << len_
              << ", subops=" << subop_num_ << std::endl;
    for (unsigned i = 0; i < subop_num_; ++i) {
      const NoFSubOp& subop = subops_[i];
      std::cerr << "  subop[" << i << "] node="
                << static_cast<unsigned int>(subop.node_id_)
                << " finished=" << (subop.is_finished() ? 1 : 0)
                << " ret=" << to_string(subop.ret_code_) << std::endl;
    }
    timeout_reported_ = true;
  }
  for (unsigned i = 0; i < subop_num_; ++i) {
    NoFSubOp& subop = subops_[i];
    if (!subop.is_finished()) {
      subop.finish(NoFSubOpRetCode::Timeout);
    }
  }
  finish(NoFOpAck::Failed);
  return true;
}

bool NoFSubmitCheckOp::CopyReplicaLatencyBreakdown(
    NoFReplicaLatencyBreakdown* out) const {
  if (out == nullptr) {
    return false;
  }
  out->Reset();
  const uint32_t count =
      subop_num_ < NOF_SUB_NUM ? subop_num_ : NOF_SUB_NUM;
  out->replica_count = count;
  for (uint32_t i = 0; i < count; ++i) {
    const NoFSubOp& subop = subops_[i];
    out->replicas[i].node_id = subop.node_id_;
    out->replicas[i].submitted = subop.latency_submitted_;
    out->replicas[i].completed = subop.latency_completed_;
    out->replicas[i].submit_ns = subop.latency_submit_ns_;
    out->replicas[i].complete_ns = subop.latency_complete_ns_;
  }
  return count > 0;
}

class NoFLocalIOEngine {
public:
  explicit NoFLocalIOEngine(NoFInitiator* initiator,
                            NoFTrafficClass traffic_class)
      : initiator_(initiator), traffic_class_(traffic_class) {}

  int prepare(uint32_t max_outstanding) {
    if (prepared_) {
      if (max_outstanding > outstanding_ops_.capacity()) {
        outstanding_ops_.reserve(max_outstanding);
      }
      return 0;
    }
    static std::mutex prepare_mutex;
    std::lock_guard<std::mutex> prepare_lock(prepare_mutex);
    if (prepared_) {
      return 0;
    }
    poll_group_ = spdk_nvme_poll_group_create(this, nullptr);
    if (poll_group_ == nullptr) {
      std::cerr << "NoF local I/O engine failed to create poll group"
                << std::endl;
      return -1;
    }
    if (max_outstanding > 0) {
      outstanding_ops_.reserve(max_outstanding);
    }

    const nof_id_vec& node_ids = initiator_->get_node_ids(traffic_class_);
    if (node_ids.empty()) {
      std::cerr << "NoF local I/O engine has no connected replica nodes"
                << std::endl;
      cleanup();
      return -1;
    }

    for (node_id_t node_id : node_ids) {
      NoFConn* conn = initiator_->get_conn(node_id, traffic_class_);
      if (conn == nullptr || !conn->is_connected() || conn->ctrlr_ == nullptr) {
        std::cerr << "NoF local I/O engine target is not connected, "
                  << "traffic_class=" << NoFTrafficClassName(traffic_class_)
                  << ", node "
                  << static_cast<unsigned int>(node_id) << std::endl;
        cleanup();
        return -1;
      }
      if (node_id >= nof_conn_vec_.size()) {
        nof_conn_vec_.resize(node_id + 1, nullptr);
      }
      if (node_id >= nof_qpair_vec_.size()) {
        nof_qpair_vec_.resize(node_id + 1, nullptr);
      }
      nof_conn_vec_[node_id] = conn;

      spdk_nvme_io_qpair_opts qpair_opts;
      spdk_nvme_ctrlr_get_default_io_qpair_opts(conn->ctrlr_, &qpair_opts,
                                                sizeof(qpair_opts));
      qpair_opts.create_only = true;
      qpair_opts.async_mode = true;
      qpair_opts.io_queue_size = ROCKSDB_NAMESPACE::NoFDBConfig::nof_nvme_io_queue_size;
      qpair_opts.io_queue_requests =
          ROCKSDB_NAMESPACE::NoFDBConfig::nof_nvme_io_queue_requests;

      spdk_nvme_qpair* qpair =
          spdk_nvme_ctrlr_alloc_io_qpair(conn->ctrlr_, &qpair_opts,
                                         sizeof(qpair_opts));
      if (qpair == nullptr) {
        std::cerr << "NoF local I/O engine failed to alloc qpair, node "
                  << static_cast<unsigned int>(node_id) << std::endl;
        cleanup();
        return -1;
      }

      int rc = spdk_nvme_poll_group_add(poll_group_, qpair);
      if (rc != 0) {
        std::cerr << "NoF local I/O engine failed to add qpair, node "
                  << static_cast<unsigned int>(node_id) << ", rc " << rc
                  << std::endl;
        spdk_nvme_ctrlr_free_io_qpair(qpair);
        cleanup();
        return -1;
      }

      rc = spdk_nvme_ctrlr_connect_io_qpair(conn->ctrlr_, qpair);
      if (rc != 0) {
        std::cerr << "NoF local I/O engine failed to connect qpair, node "
                  << static_cast<unsigned int>(node_id) << ", rc " << rc
                  << std::endl;
        spdk_nvme_poll_group_remove(poll_group_, qpair);
        spdk_nvme_ctrlr_free_io_qpair(qpair);
        cleanup();
        return -1;
      }

      nof_qpair_vec_[node_id] = qpair;
    }

    prepared_ = true;
    return 0;
  }

  bool prepared() const { return prepared_; }

  int submit(NoFSubmitCheckOp* op, bool owned_by_engine) {
    if (!prepared_) {
      std::cerr << "NoF local I/O engine is not prepared" << std::endl;
      op->finish(NoFOpAck::Failed);
      return -1;
    }
    if (disconnected_) {
      std::cerr << "NoF local I/O engine is disconnected" << std::endl;
      op->finish(NoFOpAck::Failed);
      return -1;
    }

    const uint64_t subop_num = op->get_subop_num();
    if (subop_num == 0) {
      std::cerr << "NoF local I/O submit has no replica subops" << std::endl;
      op->finish(NoFOpAck::Failed);
      return -1;
    }

    outstanding_ops_.emplace_back(op, owned_by_engine);
    NoFIOEngineRecordSubmit(op->get_io_source(), op->get_op_code(),
                            op->get_len());
    int rc = 0;
    for (unsigned i = 0; i < subop_num; ++i) {
      NoFSubOp* subop = op->get_subop(i);
      if (subop->node_id_ >= nof_qpair_vec_.size() ||
          nof_qpair_vec_[subop->node_id_] == nullptr) {
        subop->cb(NoFSubOpRetCode::InternalError);
        rc = -1;
        continue;
      }
      int submit_rc =
          initiator_->submit_subop_on_qpair(
              subop, nof_qpair_vec_[subop->node_id_], traffic_class_);
      if (submit_rc != 0) {
        rc = submit_rc;
      }
    }
    return rc;
  }

  uint32_t poll(uint32_t max_completions) {
    if (!prepared_) {
      return 0;
    }
    initiator_->poll_ctrlr();
    if (disconnected_) {
      drain_failure_once(0);
      return 0;
    }
    int64_t rc = spdk_nvme_poll_group_process_completions(
        poll_group_, max_completions, local_io_conn_disconnected_cb);
    if (rc < 0 || disconnected_) {
      drain_failure_once(rc);
      return 0;
    }
    return static_cast<uint32_t>(rc);
  }

  NoFIOCompletionStatus check(const NoFIOHandle& handle) {
    auto op = reinterpret_cast<NoFSubmitCheckOp*>(handle.impl);
    if (op == nullptr) {
      return NoFIOCompletionStatus::Invalid;
    }
    const double timeout_seconds =
        op->get_op_code() == NoFOpCode::Read ? 5.0 : 30.0;
    op->FailIfTimedOut(timeout_seconds);
    return op->completion_status();
  }

  void reap(NoFIOHandle* handle, bool delete_op) {
    auto op = reinterpret_cast<NoFSubmitCheckOp*>(handle ? handle->impl : nullptr);
    if (op == nullptr) {
      return;
    }
    auto iter = std::find_if(outstanding_ops_.begin(), outstanding_ops_.end(),
                             [op](const auto& item) { return item.first == op; });
    if (iter != outstanding_ops_.end()) {
      const bool owned_by_engine = iter->second;
      outstanding_ops_.erase(iter);
      if (delete_op && owned_by_engine) {
        delete op;
      }
    }
    handle->impl = nullptr;
  }

  bool mark_disconnected() {
    if (disconnected_) {
      return false;
    }
    disconnected_ = true;
    return true;
  }

  int finish_epoch() {
    if (!prepared_) {
      return 0;
    }
    poll(0);
    for (const auto& item : outstanding_ops_) {
      if (!item.first->completed()) {
        return -1;
      }
    }
    return outstanding_ops_.empty() ? 0 : -1;
  }

  void reset() { cleanup(); }

  ~NoFLocalIOEngine() { cleanup(); }

private:
  void drain_failure_once(int64_t rc) {
    if (failure_drained_) {
      return;
    }
    std::cerr << "NoF local I/O engine poll completion failed, rc " << rc
              << std::endl;
    disconnected_ = true;
    fail_all_unfinished();
    failure_drained_ = true;
  }

  void fail_unfinished(NoFOpBase* op) {
    const uint64_t subop_num = op->get_subop_num();
    for (unsigned i = 0; i < subop_num; ++i) {
      NoFSubOp* subop = op->get_subop(i);
      if (!subop->is_finished()) {
        subop->cb(NoFSubOpRetCode::InternalError);
      }
    }
  }

  void fail_all_unfinished() {
    for (auto& item : outstanding_ops_) {
      auto* op = item.first;
      if (!op->completed()) {
        fail_unfinished(op);
      }
    }
  }

  void cleanup() {
    if (!failure_drained_) {
      fail_all_unfinished();
      failure_drained_ = true;
    }
    for (auto& item : outstanding_ops_) {
      if (item.second) {
        delete item.first;
      }
    }
    outstanding_ops_.clear();
    for (auto qpair : nof_qpair_vec_) {
      if (qpair != nullptr) {
        if (poll_group_ != nullptr) {
          spdk_nvme_poll_group_remove(poll_group_, qpair);
        }
        spdk_nvme_ctrlr_disconnect_io_qpair(qpair);
        spdk_nvme_ctrlr_free_io_qpair(qpair);
      }
    }
    nof_qpair_vec_.clear();
    nof_conn_vec_.clear();
    if (poll_group_ != nullptr) {
      spdk_nvme_poll_group_destroy(poll_group_);
      poll_group_ = nullptr;
    }
    disconnected_ = false;
    failure_drained_ = false;
    prepared_ = false;
  }

  NoFInitiator* initiator_;
  NoFTrafficClass traffic_class_ = NoFTrafficClass::kForeground;
  std::vector<NoFConn*> nof_conn_vec_;
  std::vector<spdk_nvme_qpair*> nof_qpair_vec_;
  std::vector<std::pair<NoFSubmitCheckOp*, bool>> outstanding_ops_;
  spdk_nvme_poll_group* poll_group_ = nullptr;
  bool prepared_ = false;
  bool disconnected_ = false;
  bool failure_drained_ = false;
};

namespace {
thread_local std::unique_ptr<NoFLocalIOEngine> g_foreground_local_io_engine;
thread_local std::unique_ptr<NoFLocalIOEngine> g_background_local_io_engine;
}

static NoFLocalIOEngine* get_local_io_engine(
    NoFInitiator* initiator, NoFTrafficClass traffic_class){
  NoFTrafficClass local_class = NoFTrafficClass::kForeground;
  std::unique_ptr<NoFLocalIOEngine>* local_io_engine =
      &g_foreground_local_io_engine;
  if (traffic_class == NoFTrafficClass::kBackground) {
    local_class = NoFTrafficClass::kBackground;
    local_io_engine = &g_background_local_io_engine;
  }
  if (*local_io_engine == nullptr) {
    *local_io_engine = std::make_unique<NoFLocalIOEngine>(initiator,
                                                          local_class);
  }
  return local_io_engine->get();
}

static void cleanup_current_local_io_engine(NoFTrafficClass traffic_class) {
  std::unique_ptr<NoFLocalIOEngine>* local_io_engine =
      traffic_class == NoFTrafficClass::kBackground
          ? &g_background_local_io_engine
          : &g_foreground_local_io_engine;
  if (*local_io_engine != nullptr) {
    local_io_engine->reset();
  }
}

void local_io_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg)
{
  (void)qpair;
  auto local_io_engine = reinterpret_cast<NoFLocalIOEngine*>(arg);
  if (local_io_engine->mark_disconnected()) {
    std::cerr << "NoFClient local I/O poll completion error: disconnected"
              << std::endl;
  }
}

NoFClient::NoFClient(node_id_t whoami, bool is_flush_compaction) : whoami_(whoami), is_flush_compaction_(is_flush_compaction)
{ 
  initiator_ = NoFInitiator::get_instance(); 
}

int NoFClient::prepare_local_io(uint32_t max_outstanding){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  return local_engine->prepare(max_outstanding);
}

int NoFClient::finish_local_io_epoch(){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  return local_engine->finish_epoch();
}

void NoFClient::cleanup_local_io(){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  local_engine->reset();
}

int NoFClient::submit_prepared_local_replicated_write(NoFSubmitCheckOp* op,
                                                      uint64_t offset,
                                                      uint32_t len,
                                                      void* buffer,
                                                      NoFIOHandle* handle,
                                                      NoFIOEngineSource source) {
  if (op == nullptr || handle == nullptr || handle->impl != nullptr) {
    return -1;
  }
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::submit_prepared_local_replicated_write called "
              << "before prepare_local_io" << std::endl;
    return -1;
  }

  const nof_id_vec& node_ids = initiator_->get_node_ids(traffic_class());
  if (node_ids.empty()) {
    std::cerr << "NoFClient::submit_prepared_local_replicated_write has no "
              << "connected replica nodes" << std::endl;
    return -1;
  }

  op->Reset(NoFOpCode::Write, offset, len, buffer, source);
  op->ResetSubOps(this, node_ids);
  handle->impl = op;
  int rc = local_engine->submit(op, false);
  if (rc != 0) {
    while (!op->completed()) {
      local_engine->poll(0);
    }
    local_engine->reap(handle, false);
  }
  return rc;
}

int NoFClient::submit_prepared_local_read(NoFSubmitCheckOp* op,
                                          uint64_t offset, uint32_t len,
                                          void* buffer,
                                          NoFIOHandle* handle,
                                          NoFIOEngineSource source) {
  if (op == nullptr || handle == nullptr || handle->impl != nullptr) {
    return -1;
  }
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::submit_prepared_local_read called before "
              << "prepare_local_io" << std::endl;
    return -1;
  }

  nof_id_vec read_nodes;
  read_nodes.push_back(whoami_);
  op->Reset(NoFOpCode::Read, offset, len, buffer, source);
  op->ResetSubOps(this, read_nodes);
  handle->impl = op;
  int rc = local_engine->submit(op, false);
  if (rc != 0) {
    while (!op->completed()) {
      local_engine->poll(0);
    }
    local_engine->reap(handle, false);
  }
  return rc;
}

uint32_t NoFClient::poll_local_completions(uint32_t max_completions){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  return local_engine->poll(max_completions);
}

NoFIOCompletionStatus NoFClient::check_local_completion(
    const NoFIOHandle& handle){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  return local_engine->check(handle);
}

void NoFClient::reap_prepared_local_io(NoFIOHandle* handle){
  NoFLocalIOEngine* local_engine =
      get_local_io_engine(initiator_, traffic_class());
  local_engine->reap(handle, false);
}

void NoFClient::CleanupCurrentThreadLocalIO(NoFInitiator* initiator) {
  (void)initiator;
  cleanup_current_local_io_engine(NoFTrafficClass::kForeground);
  cleanup_current_local_io_engine(NoFTrafficClass::kBackground);
}

void NoFClient::resubmit(NoFSubOp* subop, bool qp_failed){
  (void)qp_failed;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("replica_resubmit_rejected_count");
#endif
  if (subop != nullptr) {
    subop->retry_policy_ = NoFSubOpRetryPolicy::NoRetry;
    subop->cb(NoFSubOpRetCode::InternalError);
  }
}

void NoFClient::connect(node_id_t node_id, bool qp_failed) { 
  initiator_->connect(node_id, qp_failed, traffic_class()); 
}

void NoFClient::nof_subop_cb(NoFSubOp* subop, NoFSubOpRetCode rc)
{
  NoFOpBase * nof_op = subop->nof_op_;
  if (rc == NoFSubOpRetCode::IOError) {
    nof_op->set_canceled();
  }
  double rd_timeout = 5;  // FUP-002: move lower I/O timeout policy to config.
  double wt_timeout = 60; // FUP-002: move lower I/O timeout policy to config.
  double timeout = (nof_op->get_op_code() == NoFOpCode::Read)? rd_timeout : wt_timeout;
  auto duration = std::chrono::steady_clock::now() - nof_op->get_create_time();
  double duration_s = std::chrono::duration<double>(duration).count();
  if (rc != NoFSubOpRetCode::Succeeded && duration_s > timeout) {
    rc = NoFSubOpRetCode::Timeout;
  }
  subop->ret_code_ = rc;
  subop->finish(rc);

  // all finished
  unsigned finish_num = nof_op->get_finish_num();
  if (finish_num == nof_op->get_subop_num()) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    auto wait_all = std::chrono::steady_clock::now() - nof_op->get_create_time();
    NoFDBDiagnosticsRecordStageForRequest(
        "nof_op_wait_all_us",
        static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(wait_all).count()),
        nof_op->get_trace_context());
#endif
    if (nof_op->is_canceled()) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      NoFDBDiagnosticsRecordCounter("nof_op_error_count");
#endif
      nof_op->finish(NoFOpAck::Canceled);
    } else {
      if (nof_op->is_failed()) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        NoFDBDiagnosticsRecordCounter("nof_op_error_count");
#endif
        nof_op->finish(NoFOpAck::Failed);
      } else {
        nof_op->finish(NoFOpAck::Succeeded);
      }
    }
  }
}
