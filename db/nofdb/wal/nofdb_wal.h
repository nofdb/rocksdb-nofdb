#ifndef NOFDB_WAL_H
#define NOFDB_WAL_H

#include <memory>
#include <mutex>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_committer.h"
#include "db/nofdb/wal/nofdb_wal_record.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "db/nofdb/space/nof_append_log.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/wal/rdma/rdma_control_block.h"

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

#include "db/nofdb/space/nof_append_log.h"

namespace ROCKSDB_NAMESPACE {

#define nof_log_unlikely(cond) __builtin_expect((cond), 0)
#define nof_log_likely(cond) __builtin_expect(!!(cond), 1)

void WalCompletionFunction(void* ctx, NoFOpAck ack);

class NoFDBWALPipelineState;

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
           const bool use_buffer, NoFClient* nof_client,
           uint64_t thread_num, uint32_t version,
           NOFLOG::NOFLogBuffer* buffers, uint64_t wal_id, uint64_t wal_buffer_size, NOFRdmaControlBlock* rdma_block);
  // No copying or implicits
  NoFDBWAL(const NoFDBWAL&) = delete;
  NoFDBWAL& operator=(const NoFDBWAL&) = delete;
  ~NoFDBWAL() noexcept;

  // Append data to WAL
  Status Append(const Slice& data, uint64_t thread_id, uint64_t sequence_nr, bool sync = true);
  Status SubmitDirectForegroundAppend(const Slice& data, uint64_t thread_id,
                                      uint64_t sequence_nr,
                                      NoFDBWALAppendTicket* ticket);
  Status SubmitDirectForegroundPut(const Slice& key, const Slice& value,
                                   uint64_t thread_id, uint64_t sequence_nr,
                                   NoFDBWALAppendTicket* ticket);
  Status SubmitDirectForegroundPutBatch(const NoFDBPutRecord* records,
                                        uint32_t record_count,
                                        uint64_t thread_id,
                                        NoFDBWALAppendTicket* ticket);
  Status CheckDirectForegroundAppend(NoFDBWALAppendTicket* ticket,
                                     bool* durable);
  Status WaitDirectForegroundAppend(NoFDBWALAppendTicket* ticket);
  void ReapDirectForegroundAppend(NoFDBWALAppendTicket* ticket);
  uint32_t PollDirectForegroundAppend(uint64_t thread_id, uint32_t budget = 0);
  // Sync buffer from heap to I/O
  Status DataSync(uint64_t thread_id);
  // Ensure WAL in heap buffer/DMA buffer is persisted to storage
  Status Sync();
  // Replay all changes present in this WAL to the memtable
  Status Replay(NoFDBMemtable* mem, SequenceNumber* seq);
  // Closes the WAL gracefully (sync, free buffers)
  Status Close(uint64_t thread_id);
  Status Reset();
  Status Recover(bool is_degraded_service = false);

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
  inline size_t SpaceNeeded(const size_t size, const uint64_t thread_id) {
    if (!_buffered) {
      const size_t direct_size = KHeaderWAL + KHeaderEntry + size;
      return ((direct_size + _buffsize - 1) / _buffsize) * _buffsize;
    }
    return _buff_pos[thread_id] + size + _thread_num * _buffsize;
  }
  inline Status CompactPutSpaceNeeded(const Slice& key, const Slice& value,
                                      uint64_t* aligned_len) {
    uint64_t logical_len = 0;
    return nofdb_wal_record::CompactPutWALSize(key, value, _buffsize,
                                               &logical_len, aligned_len);
  }
  inline Status CompactPutBatchSpaceNeeded(const NoFDBPutRecord* records,
                                           uint32_t record_count,
                                           uint64_t* aligned_len) {
    uint64_t logical_len = 0;
    return nofdb_wal_record::CompactPutBatchWALSize(
        records, record_count, _buffsize, &logical_len, aligned_len);
  }
  inline bool SpaceLeftDirectAligned(const size_t aligned_len) {
    _lock->lock();
    bool have_space = _log.SpaceLeft(aligned_len, true);
    _lock->unlock();
    return have_space;
  }
  inline bool SpaceLeftCompactPut(const Slice& key, const Slice& value) {
    uint64_t aligned_len = 0;
    Status status = CompactPutSpaceNeeded(key, value, &aligned_len);
    if (!status.ok()) {
      return false;
    }
    return SpaceLeftDirectAligned(aligned_len);
  }
  inline bool SpaceLeftCompactPutBatch(const NoFDBPutRecord* records,
                                       uint32_t record_count) {
    uint64_t aligned_len = 0;
    Status status =
        CompactPutBatchSpaceNeeded(records, record_count, &aligned_len);
    if (!status.ok()) {
      return false;
    }
    return SpaceLeftDirectAligned(aligned_len);
  }
  inline bool SpaceLeft(const size_t size, uint64_t thread_id) {
    _lock->lock();
    bool have_space = _log.SpaceLeft(SpaceNeeded(size, thread_id), false);
    _lock->unlock();
    return have_space;
  }

  inline Status MarkInactive() {
    _is_inactive = true;
    return Status::OK();
  }
  inline Status MarkActiveAndSetVersion(uint64_t version){
    _version = version;
    _is_inactive = false;
    return Status::OK();
  }
  inline bool IsInactive() { return _is_inactive; }

  // Timing
  inline TimingCounter GetPrepareAppendPerfCounter() { return prepare_append_perf_counter_; }
  inline TimingCounter GetTotalAppendPerfCounter() { return total_append_perf_counter_; }
  inline TimingCounter GetSubmitAsyncAppendPerfCounter() { return submit_async_append_perf_counter_; }
  inline TimingCounter GetSubmitSyncAppendPerfCounter() { return submit_sync_append_perf_counter_; }
  inline TimingCounter GetBufferedAppendPerfCounter() { return submit_buffered_append_perf_counter_; }
  inline TimingCounter GetSyncPerfCounter() { return sync_perf_counter_; }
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
  // Encodes the append in the on-storage format 
  Status EncodeAppend(uint64_t thread_id);
  Status BufferedFlush(uint64_t thread_id);
  // Append data to buffer or I/O if it is full
  Status BufferedAppend(const Slice& data, uint64_t thread_id, uint64_t sequence_nr);
  // Append data to storage (does not guarantee persistence)
  Status SubmitAppend(const Slice& data, bool alligned, WalOperationCompletion* ctx);
  // Append data to storage persistently
  Status DirectAppend(const Slice& data, bool alligned);
  Status ReserveDirectRange(uint64_t aligned_len, uint64_t* byte_offset);
  Status ReplayUnordered(NoFDBMemtable* mem, SequenceNumber* seq);
  uint64_t GetBufferAddr(uint64_t thread_id, uint64_t buffer_id, uint64_t offset, void** buffer_addr);
  Status SetSync(uint64_t thread_id, uint64_t buffer_id);
  Status SetAsync(uint64_t thread_id, uint64_t buffer_id);
  Status SetInit(uint64_t thread_id, uint64_t buffer_id);
  Status SetNow(uint64_t thread_id, uint64_t buffer_id);
  bool FindeBuffer(uint64_t thread_id);

  NOFLOG::NOFAppendLog _log;
  NofCommitter _committer;
  bool _is_inactive = false;
  uint64_t _lba_size;
  uint64_t _min_lba;

  // buffer
  bool _buffered;
  const size_t _buffsize;
  NOFLOG::NOFLogBuffer* _buffers;
  size_t* _buff_pos;
  uint64_t* _buff_choose;
  WalOperationCompletion*** _buffer_completions;

  uint64_t _thread_num;
  uint32_t _version;
  uint64_t _wal_id;
  SpinLock* _lock;
  NoFClient* _nof_client;
  std::mutex _direct_pipeline_mu;
  std::unique_ptr<NoFDBWALPipelineState> _direct_pipeline;
  NOFRdmaControlBlock* _rdma_block;
  uint64_t* _client_write_bytes;
  uint64_t* _wal_write_bytes;
  void* _end_flag;

  // Timing
  SystemClock* const _clock;
  TimingCounter prepare_append_perf_counter_;
  TimingCounter total_append_perf_counter_;
  TimingCounter submit_async_append_perf_counter_;
  TimingCounter submit_sync_append_perf_counter_;
  TimingCounter submit_buffered_append_perf_counter_;
  TimingCounter sync_perf_counter_;
  TimingCounter replay_perf_counter_;
  TimingCounter recovery_perf_counter_;
  TimingCounter reset_perf_counter_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WAL_H
