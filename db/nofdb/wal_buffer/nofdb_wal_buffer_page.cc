#include "db/nofdb/wal_buffer/nofdb_wal_buffer_page.h"

#include <algorithm>
#include <cstring>
#include <limits>

#include <spdk/env.h>

#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_record.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint64_t kHeaderPrefixBytes =
    nofdb_wal_record::kPointBatchRecordHeaderSize - 4;

uint32_t ComputePointBatchCRC(const char* data, uint64_t logical_len) {
  uint32_t crc = crc32c::Value(data, kHeaderPrefixBytes);
  if (logical_len > nofdb_wal_record::kPointBatchRecordHeaderSize) {
    crc = crc32c::Extend(
        crc, data + nofdb_wal_record::kPointBatchRecordHeaderSize,
        logical_len - nofdb_wal_record::kPointBatchRecordHeaderSize);
  }
  return crc32c::Mask(crc);
}

bool FitsUint32(uint64_t value) {
  return value <= std::numeric_limits<uint32_t>::max();
}

Status ValidateRecordForBufferedPage(const NoFDBPutRecord& record) {
  const uint8_t op_type = static_cast<uint8_t>(record.type);
  if (!nofdb_wal_record::IsValidPointOpType(op_type)) {
    return Status::InvalidArgument("invalid buffered WAL op type");
  }
  if (record.type == NoFDBForegroundOpType::kDelete &&
      record.value.size() != 0) {
    return Status::InvalidArgument("buffered WAL delete entry has value");
  }
  if (!FitsUint32(record.key.size()) || !FitsUint32(record.value.size())) {
    return Status::InvalidArgument("buffered WAL key/value exceeds uint32");
  }
  return Status::OK();
}

}  // namespace

NoFDBWALBufferPage::NoFDBWALBufferPage(uint32_t page_size)
    : page_size_(page_size) {}

NoFDBWALBufferPage::~NoFDBWALBufferPage() {
  ReleaseWALRef();
  if (buffer_ != nullptr) {
    spdk_dma_free(buffer_);
    buffer_ = nullptr;
  }
}

Status NoFDBWALBufferPage::Init() {
  if (page_size_ == 0) {
    return Status::InvalidArgument("NoFDB WAL buffer page size is zero");
  }
  if (buffer_ != nullptr) {
    return Status::OK();
  }
  buffer_ = static_cast<char*>(spdk_dma_zmalloc(page_size_, page_size_, nullptr));
  if (buffer_ == nullptr) {
    return Status::IOError("NoFDB WAL buffer page DMA allocation failed");
  }
  std::memset(buffer_, 0, page_size_);
  return Status::OK();
}

Status NoFDBWALBufferPage::Begin(NoFDBWAL* wal, uint64_t page_id,
                                 uint64_t byte_offset,
                                 uint64_t wal_generation,
                                 uint64_t record_index) {
  if (wal == nullptr) {
    return Status::InvalidArgument("NoFDB WAL buffer page target is null");
  }
  if (buffer_ == nullptr) {
    return Status::InvalidArgument("NoFDB WAL buffer page is not initialized");
  }
  if (state_ != NoFDBWALPageState::kFree) {
    return Status::Busy("NoFDB WAL buffer page is not free");
  }
  wal_ = wal;
  wal_->Ref();
  page_id_ = page_id;
  byte_offset_ = byte_offset;
  wal_generation_ = wal_generation;
  record_index_ = record_index;
  cursor_ = nofdb_wal_record::kPointBatchRecordHeaderSize;
  record_count_ = 0;
  client_payload_bytes_ = 0;
  seal_reason_ = NoFDBWALPageSealReason::kNone;
  nof_handle_.impl = nullptr;
  state_ = NoFDBWALPageState::kBuilding;
  std::memset(buffer_, 0, nofdb_wal_record::kPointBatchRecordHeaderSize);
  return Status::OK();
}

uint64_t NoFDBWALBufferPage::EntryEncodedSize(
    const NoFDBPutRecord& record) {
  return nofdb_wal_record::kPointBatchEntryHeaderSize + record.key.size() +
         record.value.size();
}

uint32_t NoFDBWALBufferPage::PayloadCapacity(uint32_t page_size) {
  if (page_size <= nofdb_wal_record::kPointBatchRecordHeaderSize) {
    return 0;
  }
  return page_size - nofdb_wal_record::kPointBatchRecordHeaderSize;
}

uint32_t NoFDBWALBufferPage::RemainingBytes() const {
  if (cursor_ >= page_size_) {
    return 0;
  }
  return page_size_ - cursor_;
}

bool NoFDBWALBufferPage::CanAppend(const NoFDBPutRecord& record) const {
  if (state_ != NoFDBWALPageState::kBuilding) {
    return false;
  }
  const uint64_t encoded_size = EntryEncodedSize(record);
  return encoded_size <= RemainingBytes();
}

Status NoFDBWALBufferPage::Append(const NoFDBPutRecord& record) {
  if (state_ != NoFDBWALPageState::kBuilding || buffer_ == nullptr) {
    return Status::InvalidArgument("NoFDB WAL buffer page is not building");
  }
  Status status = ValidateRecordForBufferedPage(record);
  if (!status.ok()) {
    return status;
  }
  const uint64_t encoded_size = EntryEncodedSize(record);
  if (encoded_size > PayloadCapacity(page_size_)) {
    return Status::InvalidArgument(
        "NoFDB WAL buffered record exceeds one page");
  }
  if (encoded_size > RemainingBytes()) {
    return Status::Busy("NoFDB WAL buffer page is full");
  }
  char* cursor = buffer_ + cursor_;
  EncodeFixed64(cursor, record.sequence);
  cursor[8] = static_cast<char>(static_cast<uint8_t>(record.type));
  EncodeFixed32(cursor + 9, static_cast<uint32_t>(record.key.size()));
  EncodeFixed32(cursor + 13, static_cast<uint32_t>(record.value.size()));
  cursor += nofdb_wal_record::kPointBatchEntryHeaderSize;
  if (record.key.size() != 0) {
    std::memmove(cursor, record.key.data(), record.key.size());
    cursor += record.key.size();
  }
  if (record.value.size() != 0) {
    std::memmove(cursor, record.value.data(), record.value.size());
    cursor += record.value.size();
  }
  cursor_ = static_cast<uint32_t>(cursor - buffer_);
  ++record_count_;
  client_payload_bytes_ += record.key.size() + record.value.size();
  return Status::OK();
}

Status NoFDBWALBufferPage::Seal(NoFDBWALPageSealReason reason) {
  if (state_ != NoFDBWALPageState::kBuilding) {
    return Status::InvalidArgument("NoFDB WAL buffer page is not building");
  }
  if (record_count_ == 0) {
    return Status::InvalidArgument("NoFDB WAL buffer page is empty");
  }
  seal_reason_ = reason;
  state_ = NoFDBWALPageState::kSealed;
  return Status::OK();
}

Status NoFDBWALBufferPage::FinalizeForSubmit(uint64_t wal_generation,
                                             uint64_t record_index) {
  if (state_ != NoFDBWALPageState::kSealed || buffer_ == nullptr ||
      record_count_ == 0) {
    return Status::InvalidArgument("NoFDB WAL buffer page is not sealed");
  }
  if (page_size_ == 0) {
    return Status::InvalidArgument(
        "NoFDB WAL buffer page size is invalid");
  }
  EncodeFixed32(buffer_, nofdb_wal_record::kPointBatchRecordMagic);
  EncodeFixed64(buffer_ + 4, wal_generation);
  EncodeFixed64(buffer_ + 12, record_index);
  EncodeFixed32(buffer_ + 20, 1);
  EncodeFixed64(buffer_ + 24, cursor_);
  EncodeFixed32(buffer_ + 32, record_count_);
  EncodeFixed32(buffer_ + 36, 0);
  if (cursor_ < page_size_) {
    std::memset(buffer_ + cursor_, 0, page_size_ - cursor_);
  }
  EncodeFixed32(buffer_ + 36, ComputePointBatchCRC(buffer_, cursor_));
  return Status::OK();
}

void NoFDBWALBufferPage::MarkSubmitted(uint64_t byte_offset) {
  byte_offset_ = byte_offset;
  state_ = NoFDBWALPageState::kSubmitted;
}

void NoFDBWALBufferPage::MarkCompleted() {
  state_ = NoFDBWALPageState::kCompleted;
}

void NoFDBWALBufferPage::MarkFailed() {
  state_ = NoFDBWALPageState::kFailed;
}

void NoFDBWALBufferPage::ResetForFree() {
  if (nof_handle_.impl != nullptr) {
    nof_handle_.impl = nullptr;
  }
  ReleaseWALRef();
  page_id_ = 0;
  byte_offset_ = 0;
  wal_generation_ = 0;
  record_index_ = 0;
  cursor_ = 0;
  record_count_ = 0;
  client_payload_bytes_ = 0;
  seal_reason_ = NoFDBWALPageSealReason::kNone;
  state_ = NoFDBWALPageState::kFree;
}

void NoFDBWALBufferPage::ReleaseWALRef() {
  if (wal_ != nullptr) {
    NoFDBWAL* wal = wal_;
    wal_ = nullptr;
    wal->Unref();
  }
}

NoFDBWALBufferPagePool::NoFDBWALBufferPagePool(uint32_t page_size,
                                               uint32_t page_count)
    : page_size_(page_size), page_count_(page_count) {}

Status NoFDBWALBufferPagePool::Init() {
  if (!pages_.empty()) {
    return Status::OK();
  }
  if (page_size_ == 0 || page_count_ == 0) {
    return Status::InvalidArgument("invalid NoFDB WAL buffer page pool size");
  }
  pages_.reserve(page_count_);
  free_indices_.reserve(page_count_);
  for (uint32_t i = 0; i < page_count_; ++i) {
    std::unique_ptr<NoFDBWALBufferPage> page(
        new NoFDBWALBufferPage(page_size_));
    Status status = page->Init();
    if (!status.ok()) {
      return status;
    }
    pages_.push_back(std::move(page));
    free_indices_.push_back(i);
  }
  return Status::OK();
}

Status NoFDBWALBufferPagePool::Acquire(NoFDBWAL* wal, uint64_t page_id,
                                       uint64_t byte_offset,
                                       uint64_t wal_generation,
                                       uint64_t record_index,
                                       NoFDBWALBufferPage** page) {
  if (page == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL buffer page output");
  }
  *page = nullptr;
  if (free_indices_.empty()) {
    return Status::Busy("NoFDB WAL buffer page pool is empty");
  }
  const uint32_t index = free_indices_.back();
  free_indices_.pop_back();
  NoFDBWALBufferPage* acquired = pages_[index].get();
  Status status =
      acquired->Begin(wal, page_id, byte_offset, wal_generation, record_index);
  if (!status.ok()) {
    free_indices_.push_back(index);
    return status;
  }
  *page = acquired;
  return Status::OK();
}

void NoFDBWALBufferPagePool::Release(NoFDBWALBufferPage* page) {
  if (page == nullptr) {
    return;
  }
  for (uint32_t i = 0; i < pages_.size(); ++i) {
    if (pages_[i].get() == page) {
      page->ResetForFree();
      free_indices_.push_back(i);
      return;
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE
