#include "nof_client.h"
#include "nof_initiator.h"
#include "nof_conn.h"
#include "db/nofdb/nofdb_config_default.h"

#include <algorithm>

#ifdef NOFDB_ENABLE_DIAGNOSTICS
#include "db/nofdb/utils/nofdb_diagnostics.h"

using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordCounter;
using ROCKSDB_NAMESPACE::NoFDBDiagnosticsRecordStageForRequest;
#endif

static void
local_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg);
static void
local_io_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg);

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
      initiator_->submit_subop_on_qpair(subop, nof_qpair_vec_[subop->node_id_]);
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
    initiator_->submit_subop_on_qpair(subop, nof_qpair_vec_[subop->node_id_]);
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

class NoFBlockingOp : public NoFOpBase {
public:
  NoFBlockingOp(NoFOpCode op_code, uint64_t offset, uint32_t len, void* buffer,
                NoFIOEngineSource source = NoFIOEngineSource::Unknown)
      : op_code_(op_code),
        io_source_(source),
        offset_(offset),
        len_(len),
        buffer_(buffer),
        create_time_(std::chrono::steady_clock::now()) {}

  void finish(NoFOpAck r) override {
    NoFIOEngineRecordCompletion(io_source_, op_code_, len_, r);
    ack_ = r;
    finished_ = true;
  }
  void set_subops(nof_subop_vec&& subops) override {
    subops_ = std::move(subops);
    subop_num_ = subops_.size();
  }
  void set_canceled() override { is_canceled_ = true; }
  bool is_canceled() override { return is_canceled_; }
  NoFOpCode get_op_code() override { return op_code_; }
  NoFIOEngineSource get_io_source() override { return io_source_; }
  uint64_t get_offset() override { return offset_; }
  uint32_t get_len() override { return len_; }
  void* get_buffer() override { return buffer_; }
  std::chrono::steady_clock::time_point get_create_time() override {
    return create_time_;
  }
  unsigned get_finish_num() override { return succeeded_nodes_ + failed_nodes_; }
  unsigned get_subop_num() override { return subop_num_; }
  NoFSubOp* get_subop(unsigned i) override { return &subops_[i]; }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  ROCKSDB_NAMESPACE::NoFDBRequestTraceContext get_trace_context() override {
    return trace_context_;
  }
#endif
  bool is_failed() override { return failed_nodes_ > 0; }
  void add_succeeded_nodes() override { succeeded_nodes_++; }
  void add_failed_nodes() override { failed_nodes_++; }

  bool finished() const { return finished_; }
  NoFOpAck ack() const { return ack_; }

private:
  NoFOpCode op_code_;
  NoFIOEngineSource io_source_ = NoFIOEngineSource::Unknown;
  uint64_t offset_;
  uint32_t len_;
  void* buffer_;
  std::chrono::steady_clock::time_point create_time_;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  ROCKSDB_NAMESPACE::NoFDBRequestTraceContext trace_context_ =
      ROCKSDB_NAMESPACE::NoFDBDiagnosticsCurrentRequestContext();
#endif
  nof_subop_vec subops_;
  unsigned subop_num_ = 0;
  unsigned succeeded_nodes_ = 0;
  unsigned failed_nodes_ = 0;
  bool is_canceled_ = false;
  bool finished_ = false;
  NoFOpAck ack_ = NoFOpAck::Failed;
};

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

class NoFLocalIOEngine {
public:
  explicit NoFLocalIOEngine(NoFInitiator* initiator) : initiator_(initiator) {}

  int prepare() {
    if (prepared_) {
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

    for (node_id_t node_id : initiator_->get_node_ids()) {
      NoFConn* conn = initiator_->get_conn(node_id);
      if (conn == nullptr || !conn->is_connected() || conn->ctrlr_ == nullptr) {
        std::cerr << "NoF local I/O engine target is not connected, node "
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

    outstanding_ops_.emplace_back(op, owned_by_engine);
    NoFIOEngineRecordSubmit(op->get_io_source(), op->get_op_code(),
                            op->get_len());
    const uint64_t subop_num = op->get_subop_num();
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
          initiator_->submit_subop_on_qpair(subop, nof_qpair_vec_[subop->node_id_]);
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
    int64_t rc = spdk_nvme_poll_group_process_completions(
        poll_group_, max_completions, local_io_conn_disconnected_cb);
    if (rc < 0 || disconnected_) {
      std::cerr << "NoF local I/O engine poll completion failed, rc " << rc
                << std::endl;
      fail_all_unfinished();
      return 0;
    }
    return static_cast<uint32_t>(rc);
  }

  NoFIOCompletionStatus check(const NoFIOHandle& handle) const {
    auto op = reinterpret_cast<NoFSubmitCheckOp*>(handle.impl);
    if (op == nullptr) {
      return NoFIOCompletionStatus::Invalid;
    }
    return op->completion_status();
  }

  NoFOpAck wait(NoFIOHandle* handle) {
    auto op = reinterpret_cast<NoFSubmitCheckOp*>(handle ? handle->impl : nullptr);
    if (op == nullptr) {
      return NoFOpAck::Failed;
    }
    while (!op->completed()) {
      poll(0);
    }
    return op->ack();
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

  NoFOpAck submit_and_wait(NoFBlockingOp* op) {
    if (!prepared_) {
      std::cerr << "NoF local I/O engine is not prepared" << std::endl;
      return NoFOpAck::Failed;
    }

    disconnected_ = false;
    NoFIOEngineRecordSubmit(op->get_io_source(), op->get_op_code(),
                            op->get_len());
    const uint64_t subop_num = op->get_subop_num();
    for (unsigned i = 0; i < subop_num; ++i) {
      NoFSubOp* subop = op->get_subop(i);
      if (subop->node_id_ >= nof_qpair_vec_.size() ||
          nof_qpair_vec_[subop->node_id_] == nullptr) {
        subop->cb(NoFSubOpRetCode::InternalError);
        continue;
      }
      initiator_->submit_subop_on_qpair(subop, nof_qpair_vec_[subop->node_id_]);
    }

    while (!op->finished()) {
      int64_t rc = spdk_nvme_poll_group_process_completions(
          poll_group_, 0, local_io_conn_disconnected_cb);
      if (rc < 0 || disconnected_) {
        std::cerr << "NoF local I/O engine poll completion failed, rc "
                  << rc << std::endl;
        fail_unfinished(op);
        break;
      }
    }
    return op->finished() ? op->ack() : NoFOpAck::Failed;
  }

  void mark_disconnected() { disconnected_ = true; }

  void reset() { cleanup(); }

  ~NoFLocalIOEngine() { cleanup(); }

private:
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
    fail_all_unfinished();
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
        spdk_nvme_ctrlr_free_io_qpair(qpair);
      }
    }
    nof_qpair_vec_.clear();
    nof_conn_vec_.clear();
    if (poll_group_ != nullptr) {
      spdk_nvme_poll_group_destroy(poll_group_);
      poll_group_ = nullptr;
    }
    prepared_ = false;
  }

  NoFInitiator* initiator_;
  std::vector<NoFConn*> nof_conn_vec_;
  std::vector<spdk_nvme_qpair*> nof_qpair_vec_;
  std::vector<std::pair<NoFSubmitCheckOp*, bool>> outstanding_ops_;
  spdk_nvme_poll_group* poll_group_ = nullptr;
  bool prepared_ = false;
  bool disconnected_ = false;
};

static LocalConnManager* get_local_conn_mananger(NoFInitiator* initiator){
  thread_local LocalConnManager local_conn_manager(initiator);
  return &local_conn_manager;
}

static NoFLocalIOEngine* get_local_io_engine(NoFInitiator* initiator){
  thread_local NoFLocalIOEngine local_io_engine(initiator);
  return &local_io_engine;
}

void local_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg)
{
  (void)qpair;
  (void)arg;
  std::cerr << "NoFClient Local Conn poll completion error: disconnected" <<  std::endl;
}

void local_io_conn_disconnected_cb(struct spdk_nvme_qpair *qpair, void* arg)
{
  (void)qpair;
  auto local_io_engine = reinterpret_cast<NoFLocalIOEngine*>(arg);
  std::cerr << "NoFClient local I/O poll completion error: disconnected"
            << std::endl;
  local_io_engine->mark_disconnected();
}

NoFClient::NoFClient(node_id_t whoami, bool is_flush_compaction) : whoami_(whoami), is_flush_compaction_(is_flush_compaction)
{ 
  initiator_ = NoFInitiator::get_instance(); 
  node_ids_ = initiator_->get_node_ids();  
}

void NoFClient::send_subops_to_initiator(NoFOpBase* nof_op) {
  uint64_t subop_num = nof_op->get_subop_num(); //极端情况下，nofop_num会先一步完成并由回调函数调用finish释放，导致最后一次for循环引用空指针，因此这里将subop_num提前赋值给变量
  for(unsigned i = 0; i < subop_num; ++i) {
    initiator_->enqueue_subop_to_background(nof_op->get_subop(i));
  }
}

int NoFClient::submit_local_replicated_write_batch(
    const std::vector<NoFIORequest>& batch_ios){
  if(!is_flush_compaction_) return -1; // not support

  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);

  std::vector<NoFSubOp*> submit_subops; // vector 为临时变量, 本次任务完成后释放, subop 的生命周期由 OP 管理
  for(auto single_io : batch_ios){
    NoFOpBase* nof_op = new NoFOp<decltype(&local_cb_fn), local_cb_ctx*>(NoFOpCode::Write, 
                                                                         single_io.offset, single_io.len, single_io.buffer,
                                                                         local_cb_fn, local_conn_manager->GetCtx(),
                                                                         single_io.source);
    // construct replication
    nof_subop_vec nof_subops;
    for (node_id_t node_id: node_ids_) {
      nof_subops.emplace_back(this, node_id, nof_op, true,
                              NoFSubOpRetryPolicy::NoRetry);
    }
    local_conn_manager->GetCtx()->num_running++;
    nof_op->set_subops(std::move(nof_subops));
    NoFIOEngineRecordSubmit(single_io.source, NoFOpCode::Write,
                            single_io.len);
    // add to submit_subops
    uint64_t subop_num = nof_op->get_subop_num();
    for(unsigned i = 0; i < subop_num; ++i) {
      submit_subops.emplace_back(nof_op->get_subop(i));
    }
  }
  return local_conn_manager->submit(submit_subops);
}

int NoFClient::submit_local_read_batch(
    const std::vector<NoFIORequest>& batch_ios){
  if(!is_flush_compaction_) return -1; // not support

  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);

  std::vector<NoFSubOp*> submit_subops; // vector 为临时变量, 本次任务完成后释放, subop 的生命周期由 OP 管理
  for(auto single_io : batch_ios){
    NoFOpBase* nof_op = new NoFOp<decltype(&local_cb_fn), local_cb_ctx*>(NoFOpCode::Read,
                                                                         single_io.offset, single_io.len, single_io.buffer,
                                                                         local_cb_fn, local_conn_manager->GetCtx(),
                                                                         single_io.source);
    // construct replication
    nof_subop_vec nof_subops;
    nof_subops.emplace_back(this, whoami_, nof_op, true,
                            NoFSubOpRetryPolicy::NoRetry); // TODO: Load Balance
    nof_op->set_subops(std::move(nof_subops));
    NoFIOEngineRecordSubmit(single_io.source, NoFOpCode::Read,
                            single_io.len);
    // add to submit_subops
    submit_subops.emplace_back(nof_op->get_subop(0));
    local_conn_manager->GetCtx()->num_running++;
  }
  return local_conn_manager->submit(submit_subops);
}

int NoFClient::wait_local_batch(){
  if(!is_flush_compaction_) return -1; // not support
  LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);
  return local_conn_manager->poll_completion();
}

int NoFClient::prepare_local_io(){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  return local_engine->prepare();
}

void NoFClient::cleanup_local_io(){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  local_engine->reset();
}

int NoFClient::submit_local_replicated_write(uint64_t offset, uint32_t len,
                                             void* buffer,
                                             NoFIOHandle* handle,
                                             NoFIOEngineSource source){
  if (handle == nullptr || handle->impl != nullptr) {
    return -1;
  }
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::submit_local_replicated_write called before "
              << "prepare_local_io" << std::endl;
    return -1;
  }

  auto nof_op =
      new NoFSubmitCheckOp(NoFOpCode::Write, offset, len, buffer, source);
  nof_subop_vec nof_subops;
  for (node_id_t node_id: node_ids_) {
    nof_subops.emplace_back(this, node_id, nof_op, true,
                            NoFSubOpRetryPolicy::NoRetry);
  }
  nof_op->set_subops(std::move(nof_subops));
  handle->impl = nof_op;
  return local_engine->submit(nof_op, true);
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
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::submit_prepared_local_replicated_write called "
              << "before prepare_local_io" << std::endl;
    return -1;
  }

  op->Reset(NoFOpCode::Write, offset, len, buffer, source);
  op->ResetSubOps(this, node_ids_);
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

int NoFClient::submit_local_read(uint64_t offset, uint32_t len, void* buffer,
                                 NoFIOHandle* handle,
                                 NoFIOEngineSource source) {
  if (handle == nullptr || handle->impl != nullptr) {
    return -1;
  }
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::submit_local_read called before "
              << "prepare_local_io" << std::endl;
    return -1;
  }

  auto nof_op =
      new NoFSubmitCheckOp(NoFOpCode::Read, offset, len, buffer, source);
  nof_subop_vec nof_subops;
  nof_subops.emplace_back(this, whoami_, nof_op, true,
                          NoFSubOpRetryPolicy::NoRetry);
  nof_op->set_subops(std::move(nof_subops));
  handle->impl = nof_op;
  return local_engine->submit(nof_op, true);
}

int NoFClient::submit_prepared_local_read(NoFSubmitCheckOp* op,
                                          uint64_t offset, uint32_t len,
                                          void* buffer,
                                          NoFIOHandle* handle,
                                          NoFIOEngineSource source) {
  if (op == nullptr || handle == nullptr || handle->impl != nullptr) {
    return -1;
  }
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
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
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  return local_engine->poll(max_completions);
}

NoFIOCompletionStatus NoFClient::check_local_completion(
    const NoFIOHandle& handle){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  return local_engine->check(handle);
}

NoFIOResult NoFClient::wait_local_completion(NoFIOHandle* handle){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  return local_engine->wait(handle);
}

void NoFClient::reap_local_io(NoFIOHandle* handle){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  local_engine->reap(handle, true);
}

void NoFClient::reap_prepared_local_io(NoFIOHandle* handle){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  local_engine->reap(handle, false);
}

NoFIOResult NoFClient::write_replicated_blocking(uint64_t offset, uint32_t len,
                                                 void* buffer,
                                                 NoFIOEngineSource source){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::write_replicated_blocking called before "
              << "prepare_local_io" << std::endl;
    return NoFOpAck::Failed;
  }

  NoFBlockingOp nof_op(NoFOpCode::Write, offset, len, buffer, source);
  nof_subop_vec nof_subops;
  for (node_id_t node_id: node_ids_) {
    nof_subops.emplace_back(this, node_id, &nof_op, true,
                            NoFSubOpRetryPolicy::NoRetry);
  }
  nof_op.set_subops(std::move(nof_subops));
  return local_engine->submit_and_wait(&nof_op);
}

NoFIOResult NoFClient::read_blocking(uint64_t offset, uint32_t len,
                                     void* buffer,
                                     NoFIOEngineSource source){
  NoFLocalIOEngine* local_engine = get_local_io_engine(initiator_);
  if (!local_engine->prepared()) {
    std::cerr << "NoFClient::read_blocking called before prepare_local_io"
              << std::endl;
    return NoFOpAck::Failed;
  }

  NoFBlockingOp nof_op(NoFOpCode::Read, offset, len, buffer, source);
  nof_subop_vec nof_subops;
  nof_subops.emplace_back(this, whoami_, &nof_op, true,
                          NoFSubOpRetryPolicy::NoRetry);
  nof_op.set_subops(std::move(nof_subops));
  return local_engine->submit_and_wait(&nof_op);
}

void NoFClient::resubmit(NoFSubOp* subop, bool qp_failed){
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("replica_resubmit_count");
#endif
  if(subop->is_local) {
    LocalConnManager* local_conn_manager = get_local_conn_mananger(initiator_);
    local_conn_manager->resubmit(subop, qp_failed);
  } else {
    initiator_->enqueue_subop_to_background(subop);
  }
}

void NoFClient::send_subop_to_initiator(NoFSubOp* subop) {
  initiator_->enqueue_subop_to_background(subop);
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
