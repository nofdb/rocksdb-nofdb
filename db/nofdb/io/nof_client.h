#ifndef NOF_CLIENT_H
#define NOF_CLIENT_H

#include "nof_common.h"
#include "nof_op.h"

class NoFSubOp;

using NoFIOResult = NoFOpAck;

enum class NoFIOCompletionStatus {
  Invalid = 0,
  InProgress,
  Succeeded,
  Failed,
  Canceled,
};

struct NoFIOHandle {
  void* impl = nullptr;
};

class NoFSubmitCheckOp : public NoFOpBase {
public:
  NoFSubmitCheckOp() = default;
  NoFSubmitCheckOp(NoFOpCode op_code, uint64_t offset, uint32_t len,
                   void* buffer,
                   NoFIOEngineSource source = NoFIOEngineSource::Unknown) {
    Reset(op_code, offset, len, buffer, source);
  }

  void Reset(NoFOpCode op_code, uint64_t offset, uint32_t len, void* buffer,
             NoFIOEngineSource source = NoFIOEngineSource::Unknown);
  void ResetSubOps(NoFClient* nof_client, const nof_id_vec& node_ids);

  void finish(NoFOpAck r) override;
  void set_subops(nof_subop_vec&& subops) override;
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

  bool completed() const { return completed_; }
  NoFOpAck ack() const { return ack_; }
  NoFIOCompletionStatus completion_status() const;
  bool FailIfTimedOut(double timeout_seconds);
  bool CopyReplicaLatencyBreakdown(NoFReplicaLatencyBreakdown* out) const;

private:
  NoFOpCode op_code_ = NoFOpCode::Write;
  NoFIOEngineSource io_source_ = NoFIOEngineSource::Unknown;
  uint64_t offset_ = 0;
  uint32_t len_ = 0;
  void* buffer_ = nullptr;
  std::chrono::steady_clock::time_point create_time_{};
  std::chrono::steady_clock::time_point completion_time_{};
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  ROCKSDB_NAMESPACE::NoFDBRequestTraceContext trace_context_;
#endif
  nof_subop_vec subops_;
  unsigned subop_num_ = 0;
  unsigned succeeded_nodes_ = 0;
  unsigned failed_nodes_ = 0;
  bool is_canceled_ = false;
  bool completed_ = false;
  bool timeout_reported_ = false;
  NoFOpAck ack_ = NoFOpAck::Failed;
};

class NoFClient {
public:
  void resubmit(NoFSubOp* subop, bool qp_failed);

  int prepare_local_io(uint32_t max_outstanding = 0);
  int finish_local_io_epoch();
  void cleanup_local_io();
  int submit_prepared_local_replicated_write(NoFSubmitCheckOp* op,
                                             uint64_t offset, uint32_t len,
                                             void* buffer,
                                             NoFIOHandle* handle,
                                             NoFIOEngineSource source =
                                                 NoFIOEngineSource::Unknown);
  int submit_prepared_local_read(NoFSubmitCheckOp* op, uint64_t offset,
                                 uint32_t len, void* buffer,
                                 NoFIOHandle* handle,
                                 NoFIOEngineSource source =
                                     NoFIOEngineSource::Unknown);
  uint32_t poll_local_completions(uint32_t max_completions = 0);
  NoFIOCompletionStatus check_local_completion(const NoFIOHandle& handle);
  void reap_prepared_local_io(NoFIOHandle* handle);
  static void CleanupCurrentThreadLocalIO(NoFInitiator* initiator);

  void nof_subop_cb(NoFSubOp* subop, NoFSubOpRetCode rc);

  explicit NoFClient(node_id_t whoami_, bool is_flush_compaction=false);
  ~NoFClient() {}

  NoFInitiator* get_nof_initiator() { return initiator_; }
  void connect(node_id_t node_id, bool qp_failed=false);
  bool is_background_io() const { return is_flush_compaction_; }

private:
  node_id_t whoami_;
  NoFInitiator* initiator_ = nullptr;
  bool is_flush_compaction_ = false;
  NoFTrafficClass traffic_class() const {
    return is_flush_compaction_ ? NoFTrafficClass::kBackground
                                : NoFTrafficClass::kForeground;
  }
};

#endif // NOF_CLIENT_H
