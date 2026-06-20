#ifndef NOFDB_WAL_H
#define NOFDB_WAL_H

#include <memory>
#include <mutex>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/io/nof_common.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "db/nofdb/wal/nofdb_wal_record.h"
#include "db/nofdb/wal/nofdb_wal_segment_control.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "db/nofdb/space/nof_append_log.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/ref_counter.h"

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

#include "db/nofdb/space/nof_append_log.h"

class NoFClient;

namespace ROCKSDB_NAMESPACE {

#define nof_log_unlikely(cond) __builtin_expect((cond), 0)
#define nof_log_likely(cond) __builtin_expect(!!(cond), 1)

class NoFDBWALPipelineState;
class NoFDBMemtable;
class SystemClock;

class NoFDBWALAppendTicket {
public:
  bool Valid() const { return impl_ != nullptr; }

private:
  friend class NoFDBWAL;
  friend class NoFDBWALPipelineState;
  void* impl_ = nullptr;
};

class NoFDBWAL : public RefCounter {
  friend class NoFDBWALPipelineState;
public:
  NoFDBWAL(const NOFLOG::DeviceInfo& info,
           const uint64_t min_lba, const uint64_t max_lba,
           NoFClient* nof_client,
           uint64_t thread_num, uint32_t version,
           uint64_t wal_id, uint64_t wal_buffer_size);
  // No copying or implicits
  NoFDBWAL(const NoFDBWAL&) = delete;
  NoFDBWAL& operator=(const NoFDBWAL&) = delete;
  ~NoFDBWAL() noexcept;

  Status SubmitForegroundOpBatch(const NoFDBPutRecord* records,
                                 uint32_t record_count,
                                 uint64_t thread_id,
                                 NoFDBWALAppendTicket* ticket);
  Status ReserveForegroundBufferedRecord(uint64_t aligned_len,
                                         uint64_t* byte_offset,
                                         uint64_t* wal_generation,
                                         uint64_t* record_index);
  Status SubmitForegroundBufferedRecord(uint64_t byte_offset, void* buffer,
                                        uint32_t size,
                                        NoFSubmitCheckOp* op,
                                        NoFIOHandle* handle);
  void RecordForegroundBufferedWriteBytes(uint64_t thread_id,
                                          uint64_t client_bytes,
                                          uint64_t wal_bytes);
  uint32_t PollForegroundBufferedRecord(uint64_t thread_id,
                                        uint32_t budget = 0);
  NoFIOCompletionStatus CheckForegroundBufferedRecord(
      const NoFIOHandle& handle);
  void ReapForegroundBufferedRecord(NoFIOHandle* handle);
  Status CheckForegroundAppend(NoFDBWALAppendTicket* ticket,
                               bool* durable);
  void ReapForegroundAppend(NoFDBWALAppendTicket* ticket);
  uint32_t PollForegroundAppend(uint64_t thread_id, uint32_t budget = 0);
  bool CopyForegroundAppendReplicaLatency(
      const NoFDBWALAppendTicket* ticket,
      NoFReplicaLatencyBreakdown* out) const;
  // Replay all changes present in this WAL to the memtable
  Status Replay(NoFDBMemtable* mem, SequenceNumber* seq);
  // Closes the WAL gracefully. Foreground append tickets must be reaped by the
  // owner worker before rotation publishes a new WAL.
  Status Close(uint64_t thread_id);
  Status BeginLocalReuse();
  Status PrepareFreshResetWriteWindow(uint64_t progress_bytes,
                                      uint64_t max_window_bytes,
                                      void* buffer,
                                      uint64_t buffer_capacity,
                                      uint64_t* offset, uint32_t* len,
                                      bool* done_after_window);
  Status ResetForFreshOpenDestructive(uint64_t max_window_bytes);
  Status RecoverGeneration(uint64_t generation);

  // status
  inline bool Empty() {
    _lock->lock();
    bool is_empty = _log.Empty();
    _lock->unlock();
    return is_empty;}
  inline uint64_t SpaceAvailable() const {
    _lock->lock();
    uint64_t space_left = _log.SpaceAvailable();
    _lock->unlock();
    return space_left;}
  inline Status PointBatchSpaceNeeded(const NoFDBPutRecord* records,
                                      uint32_t record_count,
                                      uint64_t* aligned_len) {
    uint64_t logical_len = 0;
    return nofdb_wal_record::PointBatchWALSize(
        records, record_count, NoFDBConfig::wal_block_size, &logical_len,
        aligned_len);
  }
  inline bool SpaceLeftForegroundAligned(const size_t aligned_len) {
    _lock->lock();
    bool have_space = _log.SpaceLeft(aligned_len, true);
    _lock->unlock();
    return have_space;
  }
  inline bool SpaceLeftPointBatch(const NoFDBPutRecord* records,
                                  uint32_t record_count) {
    uint64_t aligned_len = 0;
    Status status =
        PointBatchSpaceNeeded(records, record_count, &aligned_len);
    if (!status.ok()) {
      return false;
    }
    return SpaceLeftForegroundAligned(aligned_len);
  }
  inline Status MarkInactive() {
    _is_inactive = true;
    return Status::OK();
  }
  Status MarkActiveAndSetGeneration(uint64_t generation);
  inline bool IsInactive() { return _is_inactive; }
  inline uint64_t generation() const { return _generation; }
  inline uint64_t wal_id() const { return _wal_id; }
  inline uint64_t append_lba_offset() const {
    return (_log.GetWriteHead() - _min_lba) * _lba_size;
  }
  inline uint64_t next_record_index() const { return _next_record_index; }
  inline uint64_t record_area_start_offset() const {
    return _record_area_start_offset;
  }

  // Timing
  inline TimingCounter GetReplayPerfCounter() { return replay_perf_counter_; }
  inline TimingCounter GetRecoveryPerfCounter() { return recovery_perf_counter_; }
  inline TimingCounter GetResetPerfCounter() { return reset_perf_counter_; }

  uint64_t GetClientBytes(){
    uint64_t all_client_write_bytes = 0;
    for(uint64_t i = 0; i < _thread_num; i++){
      all_client_write_bytes = all_client_write_bytes + _client_write_bytes[i];
      _client_write_bytes[i] = 0;
    }
    return all_client_write_bytes;
  }
  uint64_t GetWalWriteBytes(){
    uint64_t all_wal_write_bytes = 0;
    for(uint64_t i = 0; i < _thread_num; i++){
      all_wal_write_bytes = all_wal_write_bytes + _wal_write_bytes[i];
      _wal_write_bytes[i] = 0;
    }
    return all_wal_write_bytes;
  }

 private:
  Status ReserveForegroundRecord(uint64_t aligned_len, uint64_t* byte_offset,
                                 uint64_t* wal_generation,
                                 uint64_t* record_index);
  Status WriteReplicatedRangeAndWait(uint64_t byte_offset, void* buffer,
                                     uint64_t size,
                                     NoFIOEngineSource source);
  Status ReplayUnordered(NoFDBMemtable* mem, SequenceNumber* seq);
  Status ReadSegmentControl(NoFDBWALSegmentControl* control);
  Status WriteSegmentControl(NoFDBWALSegmentState state,
                             uint64_t durable_end_offset);
  uint64_t RecoverScanEndOffset(
      const NoFDBWALSegmentControl& control) const;

  NOFLOG::NOFAppendLog _log;
  bool _is_inactive = false;
  uint64_t _lba_size;
  uint64_t _min_lba;

  const size_t _buffsize;
  const uint64_t _record_area_start_offset;

  uint64_t _thread_num;
  uint64_t _generation;
  uint64_t _next_record_index = 1;
  uint64_t _wal_id;
  SpinLock* _lock;
  NoFClient* _nof_client;
  std::mutex _foreground_pipeline_mu;
  std::unique_ptr<NoFDBWALPipelineState> _foreground_pipeline;
  uint64_t* _client_write_bytes;
  uint64_t* _wal_write_bytes;

  // Timing
  SystemClock* const _clock;
  TimingCounter replay_perf_counter_;
  TimingCounter recovery_perf_counter_;
  TimingCounter reset_perf_counter_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WAL_H
