#include "nof_client.h"
#include "nof_initiator.h"
#include "nof_conn.h"
#include "db/nofdb/nofdb_config_default.h"

#ifdef NOFDB_ENABLE_DIAGNOSTICS
#include "db/nofdb/utils/nofdb_diagnostics.h"

using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordCounter;
using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordStageForRequest;
#endif

static void
local_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg);

struct local_cb_ctx {
  uint32_t num_running = 0;
  int batch_ok = 0;
};

void local_cb_fn(struct local_cb_ctx *cb_ctx, NoFOpAck r){
  cb_ctx->num_running--;
  if(r != NoFOpAck::Succeeded) cb_ctx->batch_ok = -1;
}

class LocalConnManager {
  NoFInitiator* initiator_;
  std::vector<NoFConn*> nof_conn_vec_;
  std::vector<spdk_nvme_qpair*> nof_qpair_vec_;
  spdk_nvme_poll_group* poll_group_;
  local_cb_ctx* cb_ctx_;

public:
  uint32_t current_queue_depth = 0;
  LocalConnManager(NoFInitiator* initiator)
    : initiator_(initiator)
  {
    for(node_id_t node_id: initiator_->get_node_ids()){
      NoFConn* conn = initiator->get_conn(node_id);
      if (node_id >= nof_conn_vec_.size()) {
        nof_conn_vec_.resize(node_id+1, nullptr);
      }
      nof_conn_vec_[node_id] = conn;
      if(!conn->is_connected()) {
        initiator->connect(node_id); 
      }
    }
    poll_group_ = spdk_nvme_poll_group_create(this, nullptr);
    for(node_id_t node_id: initiator_->get_node_ids()) {
      NoFConn* conn = nof_conn_vec_[node_id];
      while(!conn->is_connected()){
        // polling, util connnected
      }
      struct spdk_nvme_io_qpair_opts qpair_opts;
      spdk_nvme_ctrlr_get_default_io_qpair_opts(conn->ctrlr_, &qpair_opts, sizeof(qpair_opts));
      qpair_opts.create_only = true;
      qpair_opts.async_mode = true;
      qpair_opts.io_queue_size = ROCKSDB_NAMESPACE::NoFDBConfig::nof_nvme_io_queue_size;
      qpair_opts.io_queue_requests = ROCKSDB_NAMESPACE::NoFDBConfig::nof_nvme_io_queue_requests;
      // create qp
      spdk_nvme_qpair* qpair = spdk_nvme_ctrlr_alloc_io_qpair(conn->ctrlr_, &qpair_opts, sizeof(qpair_opts));
      assert(qpair != NULL);
      if (node_id >= nof_qpair_vec_.size()) {
        nof_qpair_vec_.resize(node_id+1, nullptr);
      }
      int rc = 0;
      // add to poll_group
      rc = spdk_nvme_poll_group_add(poll_group_, qpair);
      if (0 != rc) {
        std::cerr << "failed to add qpair to group, node " << static_cast<unsigned int>(conn->node_id_) << ", rc " << rc  << std::endl;
        spdk_nvme_ctrlr_free_io_qpair(qpair);
        exit(-1);
      }
      // connect qpair
      rc = spdk_nvme_ctrlr_connect_io_qpair(conn->ctrlr_, qpair); 
      if (0 != rc) {
        std::cerr << "failed to connect qpair, node " << static_cast<unsigned int>(conn->node_id_) << ", rc" << rc << std::endl;
        spdk_nvme_ctrlr_free_io_qpair(qpair);
        exit(-1);
      }
      nof_qpair_vec_[node_id] = qpair;
    }
    cb_ctx_ = new local_cb_ctx; // Local Conn Manager 有一个局部唯一的 cb_ctx; 每次轮询完成 reset; 记录当前轮的剩余数量, 是否存在异常 io
  }

  local_cb_ctx* GetCtx(){ return this->cb_ctx_; }

  int submit(std::vector<NoFSubOp*>& submit_subops){
    // batch submit
    for(NoFSubOp* subop: submit_subops) {
      initiator_->nof_submit(subop, nof_qpair_vec_[subop->node_id_]);
    }
    return 0;
  }

  int poll_completion(){
    // poll_completion
    while(cb_ctx_->num_running) {
      // poll completion, if error, call resubmit: subop->nofcli->local_conn_manager->resubmit
      int64_t rc = spdk_nvme_poll_group_process_completions(poll_group_, 0, local_conn_disconnected_cb);
      if (rc < 0) {
        std::cerr << "NoFClient Local Conn poll completion error: " << rc << std::endl;
      }
    }
    int rc = cb_ctx_->batch_ok;
    cb_ctx_->batch_ok = 0; // reset 'ok' signal
    return rc;
  }

  void resubmit(NoFSubOp* subop, bool qp_failed) {
    if(qp_failed) { // reconnect
      for(node_id_t node_id: initiator_->get_node_ids()) {
        NoFConn* conn = nof_conn_vec_[node_id];
        while(!conn->is_connected()){
          // polling, util connnected
        }
        int rc = spdk_nvme_poll_group_add(poll_group_, nof_qpair_vec_[node_id]); // add to poll_group
        if (0 != rc) {
          std::cerr << "LocalConnManager: failed to add qpair to group, node " << static_cast<unsigned int>(conn->node_id_) << ", rc " << rc  << std::endl;
        }
        // connect qpair
        rc = spdk_nvme_ctrlr_reconnect_io_qpair(nof_qpair_vec_[node_id]); 
        if (0 != rc) {
          std::cerr << "LocalConnManager: failed to reconnect qpair, node " << static_cast<unsigned int>(conn->node_id_) << ", rc" << rc << std::endl;
        }
      }
    }
    initiator_->nof_submit(subop, nof_qpair_vec_[subop->node_id_]);
  }

  ~LocalConnManager() {
    for (auto qpair: nof_qpair_vec_){
      if (qpair) {
        spdk_nvme_ctrlr_free_io_qpair(qpair);
      }
    }
    spdk_nvme_poll_group_destroy(poll_group_);
    delete cb_ctx_;
  }
};

static LocalConnManager* get_local_conn_mananger(NoFInitiator* initiator){
  thread_local LocalConnManager local_conn_manager(initiator);
  return &local_conn_manager;
}

void local_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg)
{
  auto local_conn_manager = reinterpret_cast<LocalConnManager*>(arg);
  std::cerr << "NoFClient Local Conn poll completion error: disconnected" <<  std::endl;
}

NoFClient::NoFClient(node_id_t whoami, bool is_flush_compaction) : whoami_(whoami), is_flush_compaction_(is_flush_compaction)
{ 
  initiator_ = NoFInitiator::get_instance(); 
  node_ids_ = initiator_->get_node_ids();  
}

void NoFClient::send_subops_to_initiator(NoFOpBase* nof_op) {
  uint64_t subop_num = nof_op->get_subop_num(); //极端情况下，nofop_num会先一步完成并由回调函数调用finish释放，导致最后一次for循环引用空指针，因此这里将subop_num提前赋值给变量
  for(unsigned i = 0; i < subop_num; ++i) {
    initiator_->nof_submit(nof_op->get_subop(i));
  }
}

int NoFClient::batch_write(const std::vector<NoFClientIO>& batch_ios){
  if(!is_flush_compaction_) return -1; // not support

  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);

  std::vector<NoFSubOp*> submit_subops; // vector 为临时变量, 本次任务完成后释放, subop 的生命周期由 OP 管理
  for(auto single_io : batch_ios){
    NoFOpBase* nof_op = new NoFOp<decltype(&local_cb_fn), local_cb_ctx*>(NoFOpCode::Write, 
                                                                         single_io.offset, single_io.len, single_io.buffer,
                                                                         local_cb_fn, local_conn_manager->GetCtx());
    // construct replication
    nof_subop_vec nof_subops;
    for (node_id_t node_id: node_ids_) {
      nof_subops.emplace_back(this, node_id, nof_op, true); 
    }
    local_conn_manager->GetCtx()->num_running++;
    nof_op->set_subops(std::move(nof_subops));
    // add to submit_subops
    uint64_t subop_num = nof_op->get_subop_num();
    for(unsigned i = 0; i < subop_num; ++i) {
      submit_subops.emplace_back(nof_op->get_subop(i));
    }
  }
  return local_conn_manager->submit(submit_subops);
}

int NoFClient::batch_read(const std::vector<NoFClientIO>& batch_ios){
  if(!is_flush_compaction_) return -1; // not support

  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);

  std::vector<NoFSubOp*> submit_subops; // vector 为临时变量, 本次任务完成后释放, subop 的生命周期由 OP 管理
  for(auto single_io : batch_ios){
    NoFOpBase* nof_op = new NoFOp<decltype(&local_cb_fn), local_cb_ctx*>(NoFOpCode::Read,
                                                                         single_io.offset, single_io.len, single_io.buffer,
                                                                         local_cb_fn, local_conn_manager->GetCtx());
    // construct replication
    nof_subop_vec nof_subops;
    nof_subops.emplace_back(this, whoami_, nof_op, true); // TODO: Load Balance
    nof_op->set_subops(std::move(nof_subops));
    // add to submit_subops
    submit_subops.emplace_back(nof_op->get_subop(0));
    local_conn_manager->GetCtx()->num_running++;
  }
  return local_conn_manager->submit(submit_subops);
}

int NoFClient::poll_batch_completion(){
  if(!is_flush_compaction_) return -1; // not support
  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);
  return local_conn_manager->poll_completion();
}

void NoFClient::resubmit(NoFSubOp* subop, bool qp_failed){
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("replica_resubmit_count");
#endif
  if(subop->is_local) {
    LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);
    local_conn_manager->resubmit(subop, qp_failed);
  } else {
    initiator_->nof_submit(subop);
  }
}

void NoFClient::send_subop_to_initiator(NoFSubOp* subop) {
  initiator_->nof_submit(subop);
}

void NoFClient::connect(node_id_t node_id, bool qp_failed) { 
  initiator_->connect(node_id, qp_failed); 
}

void NoFClient::nof_subop_cb(NoFSubOp* subop, NoFSubOpRetCode rc)
{
  NoFOpBase * nof_op = subop->nof_op_;
  if (rc == NoFSubOpRetCode::IOError) {
    nof_op->set_canceled();
  }
  double rd_timeout = 5;  // FIXME : set by config
  double wt_timeout = 60; // FIXME : set by config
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
