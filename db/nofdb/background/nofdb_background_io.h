#ifndef NOFDB_BACKGROUND_IO_H
#define NOFDB_BACKGROUND_IO_H

#include <array>
#include <cstdint>
#include <limits>
#include <thread>
#include <vector>

#include "db/nofdb/io/nof_client.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBBackgroundIOConfig {
  uint32_t io_pool_capacity = 0;
  uint32_t read_window_dma_buffer_count = 0;
  uint64_t read_window_dma_buffer_size = 0;
  uint32_t output_sstable_dma_buffer_count = 0;
  uint64_t output_sstable_dma_buffer_size = 0;
  uint64_t dma_buffer_alignment = 0;

  Status Validate() const;
};

enum class NoFDBBackgroundIOBufferClass : uint8_t {
  kReadWindow = 0,
  kOutputSST,
  kCount,
};

struct NoFDBBackgroundIOCounter {
  uint64_t submitted_ops = 0;
  uint64_t submitted_bytes = 0;
  uint64_t completed_ops = 0;
  uint64_t completed_bytes = 0;
  uint64_t failed_ops = 0;
  uint64_t in_flight_ops = 0;
  uint64_t in_flight_bytes = 0;
  uint64_t busy_count = 0;
};

struct NoFDBBackgroundIOStats {
  static constexpr size_t kDirectionCount = 2;
  static constexpr size_t kSourceCount =
      static_cast<size_t>(NoFIOEngineSource::Count);

  std::array<std::array<NoFDBBackgroundIOCounter, kSourceCount>,
             kDirectionCount>
      counters{};
};

class NoFDBBackgroundIOHandle {
 public:
  void* buffer() const { return buffer_; }
  uint64_t buffer_capacity() const { return buffer_capacity_; }
  uint32_t slot_index() const { return slot_index_; }
  uint32_t generation() const { return generation_; }

 private:
  friend class NoFDBBackgroundIO;

  enum class State : uint8_t {
    kFree = 0,
    kAllocated,
    kSubmitted,
    kCompleted,
  };

  enum class SubmitMode : uint8_t {
    kSingle = 0,
    kChunked,
  };

  struct ChunkState {
    NoFSubmitCheckOp op;
    NoFIOHandle nof_handle;
    uint64_t offset = 0;
    uint32_t len = 0;
    uint64_t buffer_offset = 0;
    bool in_flight = false;
  };

  static constexpr uint32_t kInvalidIndex =
      std::numeric_limits<uint32_t>::max();

  NoFSubmitCheckOp op_;
  NoFIOHandle nof_handle_;
  void* buffer_ = nullptr;
  void* active_buffer_ = nullptr;
  uint64_t buffer_capacity_ = 0;
  uint32_t slot_index_ = kInvalidIndex;
  uint32_t dma_buffer_index_ = kInvalidIndex;
  NoFDBBackgroundIOBufferClass buffer_class_ =
      NoFDBBackgroundIOBufferClass::kReadWindow;
  uint32_t generation_ = 0;
  uint32_t len_ = 0;
  NoFOpCode op_code_ = NoFOpCode::Write;
  NoFIOEngineSource source_ = NoFIOEngineSource::Unknown;
  SubmitMode submit_mode_ = SubmitMode::kSingle;
  uint64_t parent_offset_ = 0;
  uint64_t parent_len_ = 0;
  uint64_t next_submit_offset_ = 0;
  uint64_t completed_bytes_ = 0;
  uint32_t in_flight_chunks_ = 0;
  uint32_t chunk_size_ = 0;
  bool chunked_failed_ = false;
  NoFIOResult parent_result_ = NoFOpAck::Succeeded;
  std::vector<ChunkState> chunks_;
  State state_ = State::kFree;
};

class NoFDBBackgroundIO {
 public:
  NoFDBBackgroundIO(uint8_t nofdb_node_id,
                    const NoFDBBackgroundIOConfig& config);
  NoFDBBackgroundIO(const NoFDBBackgroundIO&) = delete;
  NoFDBBackgroundIO& operator=(const NoFDBBackgroundIO&) = delete;
  ~NoFDBBackgroundIO();

  Status Prepare();
  void Cleanup();

  Status AllocateReadWindowIO(uint64_t min_buffer_size,
                              NoFDBBackgroundIOHandle** handle);
  Status AllocateOutputSSTIO(uint64_t min_buffer_size,
                             NoFDBBackgroundIOHandle** handle);
  Status SubmitRead(NoFDBBackgroundIOHandle* handle, uint64_t offset,
                    uint32_t len, NoFIOEngineSource source);
  Status SubmitRead(NoFDBBackgroundIOHandle* handle, uint64_t offset,
                    uint32_t len, void* buffer, NoFIOEngineSource source);
  Status SubmitWrite(NoFDBBackgroundIOHandle* handle, uint64_t offset,
                     uint32_t len, NoFIOEngineSource source);
  Status SubmitWrite(NoFDBBackgroundIOHandle* handle, uint64_t offset,
                     uint32_t len, void* buffer, NoFIOEngineSource source);
  uint32_t Poll(uint32_t budget = 0);
  Status CheckDone(NoFDBBackgroundIOHandle* handle,
                   NoFIOCompletionStatus* completion_status);
  Status Reap(NoFDBBackgroundIOHandle* handle, NoFIOResult* result);
  Status ReleaseIO(NoFDBBackgroundIOHandle* handle);
  void SetCompactionSubmissionEnabled(bool enabled);

  NoFDBBackgroundIOStats SnapshotStats() const { return stats_; }

 private:
  struct DmaBuffer {
    void* data = nullptr;
    uint64_t capacity = 0;
    bool in_use = false;
  };

  struct DmaPool {
    std::vector<DmaBuffer> buffers;
    std::vector<uint32_t> free_indices;
  };

  Status PrepareDmaPool(NoFDBBackgroundIOBufferClass buffer_class,
                        uint32_t count, uint64_t size);
  void CleanupDmaPool(DmaPool* pool);
  Status AllocateIO(NoFDBBackgroundIOBufferClass buffer_class,
                    uint64_t min_buffer_size,
                    NoFDBBackgroundIOHandle** handle);
  Status AllocateDmaBuffer(NoFDBBackgroundIOBufferClass buffer_class,
                           uint64_t min_buffer_size, uint32_t* index);
  void ReleaseDmaBuffer(NoFDBBackgroundIOBufferClass buffer_class,
                        uint32_t index);
  Status Submit(NoFDBBackgroundIOHandle* handle, NoFOpCode op_code,
                uint64_t offset, uint32_t len, void* buffer,
                NoFIOEngineSource source);
  Status SubmitSingle(NoFDBBackgroundIOHandle* handle, NoFOpCode op_code,
                      uint64_t offset, uint32_t len, void* buffer,
                      NoFIOEngineSource source);
  Status SubmitChunkedWrite(NoFDBBackgroundIOHandle* handle, uint64_t offset,
                            uint32_t len, void* buffer,
                            NoFIOEngineSource source);
  Status ProgressChunkedIO(NoFDBBackgroundIOHandle* handle);
  Status SubmitMoreChunks(NoFDBBackgroundIOHandle* handle);
  void ResetSubmissionState(NoFDBBackgroundIOHandle* handle);
  Status CheckSubmitBudget(NoFOpCode op_code, NoFIOEngineSource source);
  void RecordSubmit(NoFOpCode op_code, NoFIOEngineSource source, uint32_t len);
  void RecordComplete(NoFOpCode op_code, NoFIOEngineSource source,
                      uint32_t len, NoFIOResult result);
  void RecordBusy(NoFOpCode op_code, NoFIOEngineSource source);
  void AssertOwnerThread() const;

  const uint8_t nofdb_node_id_;
  const NoFDBBackgroundIOConfig config_;
  NoFClient nof_client_;
  bool prepared_ = false;
  bool owner_thread_set_ = false;
  std::thread::id owner_thread_;
  std::vector<NoFDBBackgroundIOHandle> handles_;
  std::array<DmaPool,
             static_cast<size_t>(NoFDBBackgroundIOBufferClass::kCount)>
      dma_pools_;
  std::vector<uint32_t> free_handle_indices_;
  NoFDBBackgroundIOStats stats_;
  bool compaction_submission_enabled_ = true;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_IO_H
