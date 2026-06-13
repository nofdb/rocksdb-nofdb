#ifndef NOFDB_WAL_RECORD_H
#define NOFDB_WAL_RECORD_H

#include <cstdint>
#include <cstring>
#include <limits>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/wal/nofdb_committer.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_wal_record {

constexpr uint32_t kCompactMagic = 0x3146574e;  // NWF1, little endian.
constexpr uint16_t kCompactVersion = 1;
constexpr uint16_t kOpPut = 1;
constexpr uint16_t kOpPutBatch = 2;
constexpr size_t kCompactPutHeaderSize = 4 + 2 + 2 + 8 + 4 + 4;
constexpr size_t kCompactPutBatchHeaderSize = 4 + 2 + 2 + 4 + 4;
constexpr size_t kCompactPutBatchEntryHeaderSize = 8 + 4 + 4;

struct CompactPutView {
  uint64_t sequence = 0;
  Slice key;
  Slice value;
};

inline uint64_t Align(uint64_t size, uint64_t block_size) {
  return ((size + block_size - 1) / block_size) * block_size;
}

inline Status CompactPutBodySize(const Slice& key, const Slice& value,
                                 uint64_t* body_size) {
  if (body_size == nullptr) {
    return Status::InvalidArgument("invalid compact WAL body size output");
  }
  if (key.size() > std::numeric_limits<uint32_t>::max() ||
      value.size() > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("compact WAL put key/value exceeds uint32");
  }
  *body_size = kCompactPutHeaderSize + key.size() + value.size();
  return Status::OK();
}

inline Status CompactPutWALSize(const Slice& key, const Slice& value,
                                uint64_t block_size, uint64_t* logical_len,
                                uint64_t* aligned_len) {
  if (logical_len == nullptr || aligned_len == nullptr) {
    return Status::InvalidArgument("invalid compact WAL size output");
  }
  uint64_t body_size = 0;
  Status status = CompactPutBodySize(key, value, &body_size);
  if (!status.ok()) {
    return status;
  }
  *logical_len = KHeaderWAL + body_size;
  *aligned_len = Align(*logical_len, block_size);
  return Status::OK();
}

inline Status CompactPutBatchBodySize(const NoFDBPutRecord* records,
                                      uint32_t record_count,
                                      uint64_t* body_size) {
  if (body_size == nullptr) {
    return Status::InvalidArgument(
        "invalid compact WAL batch body size output");
  }
  if (records == nullptr || record_count == 0) {
    return Status::InvalidArgument("invalid compact WAL put batch input");
  }
  uint64_t size = kCompactPutBatchHeaderSize;
  for (uint32_t i = 0; i < record_count; ++i) {
    const Slice& key = records[i].key;
    const Slice& value = records[i].value;
    if (key.size() > std::numeric_limits<uint32_t>::max() ||
        value.size() > std::numeric_limits<uint32_t>::max()) {
      return Status::InvalidArgument(
          "compact WAL put batch key/value exceeds uint32");
    }
    if (size > std::numeric_limits<uint64_t>::max() -
                   kCompactPutBatchEntryHeaderSize - key.size() -
                   value.size()) {
      return Status::InvalidArgument("compact WAL put batch size overflow");
    }
    size += kCompactPutBatchEntryHeaderSize + key.size() + value.size();
  }
  *body_size = size;
  return Status::OK();
}

inline Status CompactPutBatchWALSize(const NoFDBPutRecord* records,
                                     uint32_t record_count,
                                     uint64_t block_size,
                                     uint64_t* logical_len,
                                     uint64_t* aligned_len) {
  if (logical_len == nullptr || aligned_len == nullptr) {
    return Status::InvalidArgument("invalid compact WAL batch size output");
  }
  uint64_t body_size = 0;
  Status status = CompactPutBatchBodySize(records, record_count, &body_size);
  if (!status.ok()) {
    return status;
  }
  *logical_len = KHeaderWAL + body_size;
  *aligned_len = Align(*logical_len, block_size);
  return Status::OK();
}

inline bool LooksLikeCompactPut(const Slice& body) {
  return body.size() >= kCompactPutHeaderSize &&
         DecodeFixed32(body.data()) == kCompactMagic &&
         DecodeFixed16(body.data() + 4) == kCompactVersion &&
         DecodeFixed16(body.data() + 6) == kOpPut;
}

inline bool LooksLikeCompactPutBatch(const Slice& body) {
  return body.size() >= kCompactPutBatchHeaderSize &&
         DecodeFixed32(body.data()) == kCompactMagic &&
         DecodeFixed16(body.data() + 4) == kCompactVersion &&
         DecodeFixed16(body.data() + 6) == kOpPutBatch;
}

inline Status DecodeCompactPut(const Slice& body, CompactPutView* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("invalid compact WAL decode output");
  }
  if (!LooksLikeCompactPut(body)) {
    return Status::InvalidArgument("not a compact WAL put record");
  }
  const uint64_t sequence = DecodeFixed64(body.data() + 8);
  const uint32_t key_len = DecodeFixed32(body.data() + 16);
  const uint32_t value_len = DecodeFixed32(body.data() + 20);
  const uint64_t expected =
      kCompactPutHeaderSize + static_cast<uint64_t>(key_len) + value_len;
  if (expected != body.size()) {
    return Status::Corruption("compact WAL put length mismatch");
  }
  out->sequence = sequence;
  out->key = Slice(body.data() + kCompactPutHeaderSize, key_len);
  out->value = Slice(body.data() + kCompactPutHeaderSize + key_len, value_len);
  return Status::OK();
}

inline Status DecodeCompactPutBatchCount(const Slice& body,
                                         uint32_t* record_count) {
  if (record_count == nullptr) {
    return Status::InvalidArgument("invalid compact WAL batch count output");
  }
  if (!LooksLikeCompactPutBatch(body)) {
    return Status::InvalidArgument("not a compact WAL put batch record");
  }
  *record_count = DecodeFixed32(body.data() + 8);
  if (*record_count == 0) {
    return Status::Corruption("compact WAL put batch has zero records");
  }
  return Status::OK();
}

inline Status DecodeCompactPutBatchNext(const Slice& body, uint64_t* offset,
                                        CompactPutView* out) {
  if (offset == nullptr || out == nullptr) {
    return Status::InvalidArgument("invalid compact WAL batch decode output");
  }
  if (!LooksLikeCompactPutBatch(body)) {
    return Status::InvalidArgument("not a compact WAL put batch record");
  }
  if (*offset < kCompactPutBatchHeaderSize ||
      body.size() - *offset < kCompactPutBatchEntryHeaderSize) {
    return Status::Corruption("compact WAL put batch entry header truncated");
  }
  const char* entry = body.data() + *offset;
  const uint64_t sequence = DecodeFixed64(entry);
  const uint32_t key_len = DecodeFixed32(entry + 8);
  const uint32_t value_len = DecodeFixed32(entry + 12);
  const uint64_t entry_size = kCompactPutBatchEntryHeaderSize +
                              static_cast<uint64_t>(key_len) + value_len;
  if (entry_size > body.size() - *offset) {
    return Status::Corruption("compact WAL put batch entry truncated");
  }
  const char* payload = entry + kCompactPutBatchEntryHeaderSize;
  out->sequence = sequence;
  out->key = Slice(payload, key_len);
  out->value = Slice(payload + key_len, value_len);
  *offset += entry_size;
  return Status::OK();
}

inline Status EncodeCompactPutWALRecord(char* out, uint64_t capacity,
                                        uint64_t block_size,
                                        uint32_t wal_version,
                                        uint64_t sequence,
                                        const Slice& key, const Slice& value,
                                        uint64_t* logical_len,
                                        uint64_t* aligned_len) {
  if (out == nullptr) {
    return Status::InvalidArgument("invalid compact WAL output buffer");
  }
  Status status =
      CompactPutWALSize(key, value, block_size, logical_len, aligned_len);
  if (!status.ok()) {
    return status;
  }
  if (*aligned_len > capacity) {
    return Status::InvalidArgument("compact WAL record exceeds slot capacity");
  }

  const uint64_t body_size = *logical_len - KHeaderWAL;
  std::memset(out, 0, *aligned_len);
  EncodeFixed16(out, 0xff);
  EncodeFixed32(out + 2, wal_version);
  EncodeFixed64(out + 2 + 4 + 4, body_size);

  char* body = out + KHeaderWAL;
  EncodeFixed32(body, kCompactMagic);
  EncodeFixed16(body + 4, kCompactVersion);
  EncodeFixed16(body + 6, kOpPut);
  EncodeFixed64(body + 8, sequence);
  EncodeFixed32(body + 16, static_cast<uint32_t>(key.size()));
  EncodeFixed32(body + 20, static_cast<uint32_t>(value.size()));
  std::memcpy(body + kCompactPutHeaderSize, key.data(), key.size());
  std::memcpy(body + kCompactPutHeaderSize + key.size(), value.data(),
              value.size());

  uint32_t crc = crc32c::Value(body, body_size);
  crc = crc32c::Mask(crc);
  EncodeFixed32(out + 2 + 4, crc);
  return Status::OK();
}

inline Status EncodeCompactPutBatchWALRecord(char* out, uint64_t capacity,
                                             uint64_t block_size,
                                             uint32_t wal_version,
                                             const NoFDBPutRecord* records,
                                             uint32_t record_count,
                                             uint64_t* logical_len,
                                             uint64_t* aligned_len) {
  if (out == nullptr) {
    return Status::InvalidArgument("invalid compact WAL batch output buffer");
  }
  Status status = CompactPutBatchWALSize(records, record_count, block_size,
                                         logical_len, aligned_len);
  if (!status.ok()) {
    return status;
  }
  if (*aligned_len > capacity) {
    return Status::InvalidArgument(
        "compact WAL put batch exceeds slot capacity");
  }

  const uint64_t body_size = *logical_len - KHeaderWAL;
  std::memset(out, 0, *aligned_len);
  EncodeFixed16(out, 0xff);
  EncodeFixed32(out + 2, wal_version);
  EncodeFixed64(out + 2 + 4 + 4, body_size);

  char* body = out + KHeaderWAL;
  EncodeFixed32(body, kCompactMagic);
  EncodeFixed16(body + 4, kCompactVersion);
  EncodeFixed16(body + 6, kOpPutBatch);
  EncodeFixed32(body + 8, record_count);
  EncodeFixed32(body + 12, 0);

  char* cursor = body + kCompactPutBatchHeaderSize;
  for (uint32_t i = 0; i < record_count; ++i) {
    const Slice& key = records[i].key;
    const Slice& value = records[i].value;
    EncodeFixed64(cursor, records[i].sequence);
    EncodeFixed32(cursor + 8, static_cast<uint32_t>(key.size()));
    EncodeFixed32(cursor + 12, static_cast<uint32_t>(value.size()));
    cursor += kCompactPutBatchEntryHeaderSize;
    std::memcpy(cursor, key.data(), key.size());
    cursor += key.size();
    std::memcpy(cursor, value.data(), value.size());
    cursor += value.size();
  }

  uint32_t crc = crc32c::Value(body, body_size);
  crc = crc32c::Mask(crc);
  EncodeFixed32(out + 2 + 4, crc);
  return Status::OK();
}

}  // namespace nofdb_wal_record
}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_RECORD_H
