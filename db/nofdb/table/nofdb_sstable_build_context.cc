#include "db/nofdb/table/nofdb_sstable_build_context.h"

#include <algorithm>
#include <cstring>

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint64_t RestartReserveForCapacity(uint64_t capacity) {
  return std::max<uint64_t>(64, capacity / 4096);
}

bool NextEntryStartsRestart(uint32_t restart_counter) {
  return restart_counter >= NoFDBConfig::max_sstable_encoding;
}

uint64_t SharedPrefixSize(const std::string& last_key, const Slice& key,
                          uint32_t restart_counter) {
  if (NextEntryStartsRestart(restart_counter)) {
    return 0;
  }
  const Slice last_key_piece(last_key);
  const size_t min_length = std::min(last_key_piece.size(), key.size());
  size_t shared = 0;
  while (shared < min_length && last_key_piece[shared] == key[shared]) {
    ++shared;
  }
  return shared;
}

uint64_t EncodedEntryBodySize(const Slice& key, const Slice& value,
                              uint64_t shared) {
  const uint64_t non_shared = key.size() - shared;
  return VarintLength(shared) + VarintLength(non_shared) +
         VarintLength(value.size()) + non_shared + value.size();
}

}  // namespace

NoFDBSSTableBuildContext::NoFDBSSTableBuildContext() {
  restart_offsets_.reserve(1024);
}

Status NoFDBSSTableBuildContext::Reset(SSMetaData* meta, char* buffer,
                                       uint64_t capacity, uint64_t alignment,
                                       NoFIOEngineSource source) {
  if (meta == nullptr || buffer == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable build context input is null");
  }
  if (capacity <= NoFDBSSTableFormat::kFooterSize || alignment == 0) {
    return Status::InvalidArgument(
        "NoFDB SSTable build context capacity invalid");
  }

  meta_ = meta;
  buffer_ = buffer;
  capacity_ = capacity;
  alignment_ = alignment;
  body_size_ = 0;
  kv_count_ = 0;
  restart_counter_ = 0;
  started_ = false;
  finalized_ = false;
  source_ = source;
  last_key_.clear();
  restart_offsets_.clear();
  restart_offsets_.reserve(RestartReserveForCapacity(capacity));
  restart_offsets_.push_back(0);
  meta_->LBAInfo.lba_count_ = 0;
  meta_->LBAInfo.lba_offset_ = 0;
  return Status::OK();
}

uint64_t NoFDBSSTableBuildContext::EstimateSizeImpact(
    const Slice& key, const Slice& value) const {
  const uint64_t shared = SharedPrefixSize(last_key_, key, restart_counter_);
  const uint64_t restart_bytes =
      NextEntryStartsRestart(restart_counter_) ? sizeof(uint64_t) : 0;
  return EncodedEntryBodySize(key, value, shared) + restart_bytes;
}

bool NoFDBSSTableBuildContext::WouldExceed(
    const Slice& key, const Slice& value, uint64_t max_table_bytes) const {
  const uint64_t shared = SharedPrefixSize(last_key_, key, restart_counter_);
  const uint64_t estimated_body =
      body_size_ + EncodedEntryBodySize(key, value, shared);
  const uint64_t estimated_restart_count =
      restart_offsets_.size() +
      (NextEntryStartsRestart(restart_counter_) ? 1 : 0);
  const uint64_t estimated_restart_bytes =
      estimated_restart_count * sizeof(uint64_t);
  const uint64_t estimated_total =
      NoFDBSSTableFormat::PaddedSize(estimated_body + estimated_restart_bytes +
                                         NoFDBSSTableFormat::kFooterSize,
                                     alignment_);
  return estimated_total > max_table_bytes || estimated_total > capacity_;
}

Status NoFDBSSTableBuildContext::EnsureWritable(uint64_t bytes_to_append) const {
  if (finalized_) {
    return Status::InvalidArgument("NoFDB SSTable build context finalized");
  }
  if (buffer_ == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable build context is not reset");
  }
  if (bytes_to_append > capacity_ || body_size_ > capacity_ - bytes_to_append) {
    return Status::NoSpace("NoFDB SSTable build context body full");
  }
  return Status::OK();
}

void NoFDBSSTableBuildContext::AppendVarint32(uint32_t value) {
  char tmp[5];
  char* end = EncodeVarint32(tmp, value);
  AppendBytes(tmp, static_cast<uint64_t>(end - tmp));
}

void NoFDBSSTableBuildContext::AppendBytes(const char* data, uint64_t bytes) {
  std::memcpy(buffer_ + body_size_, data, bytes);
  body_size_ += bytes;
}

Status NoFDBSSTableBuildContext::Apply(const Slice& key, const Slice& value) {
  const uint64_t shared = SharedPrefixSize(last_key_, key, restart_counter_);
  Status s = EnsureWritable(EncodedEntryBodySize(key, value, shared));
  if (!s.ok()) {
    return s;
  }

  if (!started_) {
    meta_->smallest.DecodeFrom(key);
    started_ = true;
  }

  if (NextEntryStartsRestart(restart_counter_)) {
    restart_offsets_.push_back(body_size_);
    restart_counter_ = 0;
  }

  const size_t non_shared = key.size() - shared;
  AppendVarint32(static_cast<uint32_t>(shared));
  AppendVarint32(static_cast<uint32_t>(non_shared));
  AppendVarint32(static_cast<uint32_t>(value.size()));
  AppendBytes(key.data() + shared, non_shared);
  AppendBytes(value.data(), value.size());

  last_key_.resize(shared);
  last_key_.append(key.data() + shared, non_shared);
  meta_->largest.DecodeFrom(key);
  ++restart_counter_;
  ++kv_count_;
  return Status::OK();
}

Status NoFDBSSTableBuildContext::Finalize(NoFDBSSTableWriteDescriptor* desc) {
  if (desc == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable descriptor output is null");
  }
  *desc = NoFDBSSTableWriteDescriptor();
  if (finalized_) {
    return Status::InvalidArgument("NoFDB SSTable already finalized");
  }
  if (!started_ || kv_count_ == 0 || restart_offsets_.empty()) {
    return Status::InvalidArgument("NoFDB SSTable build context is empty");
  }

  const uint64_t restart_array_offset = body_size_;
  const uint64_t restart_bytes = restart_offsets_.size() * sizeof(uint64_t);
  const uint64_t unpadded_size =
      body_size_ + restart_bytes + NoFDBSSTableFormat::kFooterSize;
  const uint64_t total_size =
      NoFDBSSTableFormat::PaddedSize(unpadded_size, alignment_);
  if (total_size > capacity_) {
    return Status::NoSpace("NoFDB SSTable build output exceeds DMA buffer");
  }

  char* restart_out = buffer_ + restart_array_offset;
  for (uint64_t offset : restart_offsets_) {
    EncodeFixed64(restart_out, offset);
    restart_out += sizeof(uint64_t);
  }
  if (total_size > body_size_ + restart_bytes) {
    std::memset(buffer_ + body_size_ + restart_bytes, 0,
                total_size - body_size_ - restart_bytes);
  }
  Status s = NoFDBSSTableFormat::EncodeFooter(
      buffer_, total_size, body_size_, restart_offsets_.size(),
      restart_array_offset, kv_count_);
  if (!s.ok()) {
    return s;
  }

  meta_->kv_count = kv_count_;
  desc->meta = meta_;
  desc->data = buffer_;
  desc->bytes = total_size;
  desc->lba_offset_blocks = total_size / alignment_;
  desc->source = source_;
  finalized_ = true;
  return Status::OK();
}

void NoFDBSSTableBuildContext::Abandon() {
  meta_ = nullptr;
  buffer_ = nullptr;
  capacity_ = 0;
  alignment_ = 0;
  body_size_ = 0;
  kv_count_ = 0;
  restart_counter_ = 0;
  started_ = false;
  finalized_ = false;
  source_ = NoFIOEngineSource::Unknown;
  last_key_.clear();
  restart_offsets_.clear();
}

}  // namespace ROCKSDB_NAMESPACE
