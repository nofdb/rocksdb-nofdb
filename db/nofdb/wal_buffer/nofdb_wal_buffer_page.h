#ifndef NOFDB_WAL_BUFFER_PAGE_H
#define NOFDB_WAL_BUFFER_PAGE_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/io/nof_client.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBWAL;

enum class NoFDBWALPageState : uint8_t {
  kFree = 0,
  kBuilding,
  kSealed,
  kSubmitted,
  kCompleted,
  kFailed,
};

enum class NoFDBWALPageSealReason : uint8_t {
  kNone = 0,
  kFull,
  kExactFull,
  kIdle,
  kWalRotate,
  kMemtableSeal,
  kClose,
  kExplicitFlush,
  kLargeRecord,
};

class NoFDBWALBufferPage {
 public:
  explicit NoFDBWALBufferPage(uint32_t page_size);
  NoFDBWALBufferPage(const NoFDBWALBufferPage&) = delete;
  NoFDBWALBufferPage& operator=(const NoFDBWALBufferPage&) = delete;
  ~NoFDBWALBufferPage();

  Status Init();
  Status Begin(NoFDBWAL* wal, uint64_t page_id, uint64_t byte_offset,
               uint64_t wal_generation, uint64_t record_index);
  Status Append(const NoFDBPutRecord& record);
  Status Seal(NoFDBWALPageSealReason reason);
  Status FinalizeForSubmit(uint64_t wal_generation, uint64_t record_index);
  void MarkSubmitted(uint64_t byte_offset);
  void MarkCompleted();
  void MarkFailed();
  void ResetForFree();

  bool CanAppend(const NoFDBPutRecord& record) const;
  bool empty() const { return record_count_ == 0; }
  bool full() const { return cursor_ == page_size_; }
  uint32_t RemainingBytes() const;
  uint32_t page_size() const { return page_size_; }
  uint32_t logical_len() const { return cursor_; }
  uint32_t record_count() const { return record_count_; }
  uint64_t client_payload_bytes() const { return client_payload_bytes_; }
  uint64_t page_id() const { return page_id_; }
  uint64_t byte_offset() const { return byte_offset_; }
  uint64_t wal_generation() const { return wal_generation_; }
  uint64_t record_index() const { return record_index_; }
  NoFDBWAL* wal() const { return wal_; }
  NoFDBWALPageState state() const { return state_; }
  NoFDBWALPageSealReason seal_reason() const { return seal_reason_; }
  char* data() { return buffer_; }
  const char* data() const { return buffer_; }
  NoFSubmitCheckOp* mutable_nof_op() { return &nof_op_; }
  NoFIOHandle* mutable_nof_handle() { return &nof_handle_; }
  const NoFIOHandle& nof_handle() const { return nof_handle_; }

  static uint64_t EntryEncodedSize(const NoFDBPutRecord& record);
  static uint32_t PayloadCapacity(uint32_t page_size);

 private:
  void ReleaseWALRef();

  const uint32_t page_size_;
  char* buffer_ = nullptr;
  NoFDBWAL* wal_ = nullptr;
  uint64_t page_id_ = 0;
  uint64_t byte_offset_ = 0;
  uint64_t wal_generation_ = 0;
  uint64_t record_index_ = 0;
  uint32_t cursor_ = 0;
  uint32_t record_count_ = 0;
  uint64_t client_payload_bytes_ = 0;
  NoFDBWALPageState state_ = NoFDBWALPageState::kFree;
  NoFDBWALPageSealReason seal_reason_ = NoFDBWALPageSealReason::kNone;
  NoFSubmitCheckOp nof_op_;
  NoFIOHandle nof_handle_;
};

class NoFDBWALBufferPagePool {
 public:
  NoFDBWALBufferPagePool(uint32_t page_size, uint32_t page_count);
  NoFDBWALBufferPagePool(const NoFDBWALBufferPagePool&) = delete;
  NoFDBWALBufferPagePool& operator=(const NoFDBWALBufferPagePool&) = delete;

  Status Init();
  Status Acquire(NoFDBWAL* wal, uint64_t page_id, uint64_t byte_offset,
                 uint64_t wal_generation, uint64_t record_index,
                 NoFDBWALBufferPage** page);
  void Release(NoFDBWALBufferPage* page);
  size_t FreeCount() const { return free_indices_.size(); }
  size_t Capacity() const { return pages_.size(); }

 private:
  const uint32_t page_size_;
  const uint32_t page_count_;
  std::vector<std::unique_ptr<NoFDBWALBufferPage>> pages_;
  std::vector<uint32_t> free_indices_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_BUFFER_PAGE_H
