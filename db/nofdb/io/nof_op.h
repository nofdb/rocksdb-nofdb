#ifndef NOF_OP_H
#define NOF_OP_H

#include "db/nofdb/io/nof_io_engine_stats.h"
#include "nof_common.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"

class NoFClient;
class NoFInitiator;
class NoFOpBase;

class NoFSubOp {
public:
  NoFClient* nofcli_;
  node_id_t node_id_;
  NoFOpBase* nof_op_;
  bool is_local = false;
  NoFSubOpRetryPolicy retry_policy_ = NoFSubOpRetryPolicy::AsyncRetry;
  bool finished_ = false;
  bool latency_submitted_ = false;
  bool latency_completed_ = false;
  uint64_t latency_submit_ns_ = 0;
  uint64_t latency_complete_ns_ = 0;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  std::chrono::steady_clock::time_point submit_time_;
  uint64_t submit_count_ = 0;
#endif

  NoFSubOpRetCode ret_code_ = NoFSubOpRetCode::UnknownError;
  NoFSubOp(NoFClient* nofcli, node_id_t node_id, NoFOpBase* nof_op,
           bool is_local=false,
           NoFSubOpRetryPolicy retry_policy=NoFSubOpRetryPolicy::AsyncRetry)
    : nofcli_(nofcli),
      node_id_(node_id),
      nof_op_(nof_op),
      is_local(is_local),
      retry_policy_(retry_policy) {}

  void cb(NoFSubOpRetCode r);
  void finish(NoFSubOpRetCode r);
  void MarkLatencySubmitted();
  void MarkLatencyCompleted();
  bool is_finished() const { return finished_; }
};

typedef boost::container::small_vector<NoFSubOp, NOF_SUB_NUM> nof_subop_vec;

class NoFOpBase {
public:
  virtual ~NoFOpBase() = default;
  virtual void finish(NoFOpAck r) = 0;
  virtual void set_subops(nof_subop_vec&& subops) = 0;
  virtual void set_canceled() = 0;
  virtual bool is_canceled() = 0;
  virtual NoFOpCode get_op_code() = 0;
  virtual NoFIOEngineSource get_io_source() = 0;
  virtual uint64_t get_offset() = 0;
  virtual uint32_t get_len() = 0;
  virtual void* get_buffer() = 0;
  virtual std::chrono::steady_clock::time_point get_create_time() = 0;
  virtual unsigned get_finish_num() = 0;
  virtual unsigned get_subop_num() = 0;
  virtual NoFSubOp* get_subop(unsigned i) = 0;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  virtual ROCKSDB_NAMESPACE::NoFDBRequestTraceContext get_trace_context() = 0;
#endif
  virtual bool is_failed() = 0;
  virtual void add_succeeded_nodes() = 0;
  virtual void add_failed_nodes() = 0;
};

template <typename callback_t, typename ctx_t>
class NoFOp : public NoFOpBase{
public:
  NoFOpCode op_code_ = NoFOpCode::Write;
  NoFIOEngineSource io_source_ = NoFIOEngineSource::Unknown;
  uint64_t offset_;
  uint32_t len_;
  void* buffer_;
  callback_t cb_fn_;
  ctx_t cb_ctx_;

  std::chrono::steady_clock::time_point create_time_; // used for calculate timeout
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  ROCKSDB_NAMESPACE::NoFDBRequestTraceContext trace_context_;
#endif
  
  nof_subop_vec subops_;
  unsigned subop_num_; // equal to replicaton

  unsigned succeeded_nodes_{0}; // won't complete, single thread
  unsigned failed_nodes_{0}; // won't complete, single thread

  bool is_canceled_ = false;

  template <typename u_callback_t, typename u_ctx_t>
  explicit NoFOp(NoFOpCode op_code, uint64_t offset, uint32_t len, void* buffer, u_callback_t&& cb_fn, u_ctx_t&& cb_ctx,
                 NoFIOEngineSource io_source = NoFIOEngineSource::Unknown)
    : op_code_(op_code), io_source_(io_source), offset_(offset), len_(len), buffer_(buffer),
      cb_fn_(std::forward<u_callback_t>(cb_fn)), cb_ctx_(std::forward<u_ctx_t>(cb_ctx)),
      create_time_(std::chrono::steady_clock::now())
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      , trace_context_(ROCKSDB_NAMESPACE::NoFDBDiagnosticsCurrentRequestContext())
#endif
      {}

  void finish(NoFOpAck r) { 
    NoFIOEngineRecordCompletion(io_source_, op_code_, len_, r);
    cb_fn_(cb_ctx_, r); 
    delete this; 
  }
  void set_canceled() { is_canceled_ = true; }
  bool is_canceled() { return is_canceled_; }
  void set_subops(nof_subop_vec&& subops) { subops_ = subops; subop_num_ = subops.size(); }
  NoFOpCode get_op_code() { return op_code_; }
  NoFIOEngineSource get_io_source() { return io_source_; }
  uint64_t get_offset()   { return offset_; }
  uint32_t get_len()      { return len_; }
  void* get_buffer()      { return buffer_; }
  std::chrono::steady_clock::time_point get_create_time() { return create_time_; }
  unsigned get_finish_num() { return succeeded_nodes_ + failed_nodes_; }
  unsigned get_subop_num() { return subop_num_; }
  virtual NoFSubOp* get_subop(unsigned i) { return &subops_[i]; };
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  ROCKSDB_NAMESPACE::NoFDBRequestTraceContext get_trace_context() { return trace_context_; }
#endif
  bool is_failed() { return failed_nodes_ > 0; }
  void add_succeeded_nodes() { succeeded_nodes_++; }
  void add_failed_nodes()    { failed_nodes_++; }
};


//------------------------------------------LOG_COMPLETION-----------------------------------------------------------------
// typedef void (*log_complete_function)(void* ctx);

// void AppendCompleteFunction(void* ctx);

// typedef struct{
//   bool finished;
//   uint64_t error_code;
// } LogOperationCompletion;
//------------------------------------------LOG_COMPLETION-----------------------------------------------------------------

#endif // NOF_OP_H
