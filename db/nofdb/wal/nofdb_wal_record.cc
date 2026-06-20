#include "db/nofdb/wal/nofdb_wal_record.h"

#include <cstring>
#include <limits>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_wal_record {

namespace {

constexpr uint64_t kHeaderPrefixBytes = kPointBatchRecordHeaderSize - 4;

uint32_t ComputePointBatchCRC(const char* data, uint64_t logical_len) {
  uint32_t crc = crc32c::Value(data, kHeaderPrefixBytes);
  if (logical_len > kPointBatchRecordHeaderSize) {
    crc = crc32c::Extend(crc, data + kPointBatchRecordHeaderSize,
                         logical_len - kPointBatchRecordHeaderSize);
  }
  return crc32c::Mask(crc);
}

bool FitsUint32(uint64_t value) {
  return value <= std::numeric_limits<uint32_t>::max();
}

}  // namespace

uint64_t Align(uint64_t size, uint64_t block_size) {
  return ((size + block_size - 1) / block_size) * block_size;
}

bool IsValidPointOpType(uint8_t type) {
  return type == static_cast<uint8_t>(NoFDBForegroundOpType::kPut) ||
         type == static_cast<uint8_t>(NoFDBForegroundOpType::kDelete);
}

Status PointBatchBodySize(const NoFDBPutRecord* records,
                          uint32_t record_count, uint64_t* body_size) {
  if (body_size == nullptr) {
    return Status::InvalidArgument("invalid point WAL body size output");
  }
  if (records == nullptr || record_count == 0) {
    return Status::InvalidArgument("invalid point WAL batch input");
  }

  uint64_t size = 0;
  for (uint32_t i = 0; i < record_count; ++i) {
    const Slice& key = records[i].key;
    const Slice& value = records[i].value;
    const uint8_t op_type = static_cast<uint8_t>(records[i].type);
    if (!IsValidPointOpType(op_type)) {
      return Status::InvalidArgument("invalid point WAL op type");
    }
    if (records[i].type == NoFDBForegroundOpType::kDelete &&
        value.size() != 0) {
      return Status::InvalidArgument("point WAL delete entry has value");
    }
    if (key.size() > std::numeric_limits<uint32_t>::max() ||
        value.size() > std::numeric_limits<uint32_t>::max()) {
      return Status::InvalidArgument("point WAL key/value exceeds uint32");
    }
    if (size > std::numeric_limits<uint64_t>::max() -
                   kPointBatchEntryHeaderSize - key.size() - value.size()) {
      return Status::InvalidArgument("point WAL body size overflow");
    }
    size += kPointBatchEntryHeaderSize + key.size() + value.size();
  }
  *body_size = size;
  return Status::OK();
}

Status PointBatchWALSize(const NoFDBPutRecord* records, uint32_t record_count,
                         uint64_t block_size, uint64_t* logical_len,
                         uint64_t* aligned_len) {
  if (logical_len == nullptr || aligned_len == nullptr) {
    return Status::InvalidArgument("invalid point WAL size output");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("point WAL block size is zero");
  }
  uint64_t body_size = 0;
  Status status = PointBatchBodySize(records, record_count, &body_size);
  if (!status.ok()) {
    return status;
  }
  if (body_size > std::numeric_limits<uint64_t>::max() -
                      kPointBatchRecordHeaderSize) {
    return Status::InvalidArgument("point WAL logical size overflow");
  }
  *logical_len = kPointBatchRecordHeaderSize + body_size;
  *aligned_len = Align(*logical_len, block_size);
  return Status::OK();
}

Status EncodePointBatchWALRecord(char* out, uint64_t capacity,
                                 uint64_t block_size,
                                 uint64_t wal_generation,
                                 uint64_t record_index,
                                 const NoFDBPutRecord* records,
                                 uint32_t record_count,
                                 uint64_t* logical_len,
                                 uint64_t* aligned_len) {
  if (out == nullptr) {
    return Status::InvalidArgument("invalid point WAL output buffer");
  }
  Status status = PointBatchWALSize(records, record_count, block_size,
                                    logical_len, aligned_len);
  if (!status.ok()) {
    return status;
  }
  if (*aligned_len > capacity) {
    return Status::InvalidArgument("point WAL batch exceeds slot capacity");
  }
  const uint64_t lba_count = *aligned_len / block_size;
  if (!FitsUint32(lba_count)) {
    return Status::InvalidArgument("point WAL record LBA count exceeds uint32");
  }

  EncodeFixed32(out, kPointBatchRecordMagic);
  EncodeFixed64(out + 4, wal_generation);
  EncodeFixed64(out + 12, record_index);
  EncodeFixed32(out + 20, static_cast<uint32_t>(lba_count));
  EncodeFixed64(out + 24, *logical_len);
  EncodeFixed32(out + 32, record_count);
  EncodeFixed32(out + 36, 0);

  char* cursor = out + kPointBatchRecordHeaderSize;
  for (uint32_t i = 0; i < record_count; ++i) {
    const Slice& key = records[i].key;
    const Slice& value = records[i].value;
    EncodeFixed64(cursor, records[i].sequence);
    cursor[8] = static_cast<char>(static_cast<uint8_t>(records[i].type));
    EncodeFixed32(cursor + 9, static_cast<uint32_t>(key.size()));
    EncodeFixed32(cursor + 13, static_cast<uint32_t>(value.size()));
    cursor += kPointBatchEntryHeaderSize;
    if (key.size() != 0) {
      if (cursor != key.data()) {
        std::memmove(cursor, key.data(), key.size());
      }
      cursor += key.size();
    }
    if (value.size() != 0) {
      if (cursor != value.data()) {
        std::memmove(cursor, value.data(), value.size());
      }
      cursor += value.size();
    }
  }
  if (static_cast<uint64_t>(cursor - out) != *logical_len) {
    return Status::Corruption("point WAL encoded size mismatch");
  }

  if (*aligned_len > *logical_len) {
    std::memset(out + *logical_len, 0, *aligned_len - *logical_len);
  }
  EncodeFixed32(out + 36, ComputePointBatchCRC(out, *logical_len));
  return Status::OK();
}

Status DecodePointBatchHeaderPrefix(const char* data, uint64_t available_bytes,
                                    uint64_t block_size,
                                    PointBatchHeader* header) {
  if (data == nullptr || header == nullptr) {
    return Status::InvalidArgument("invalid point WAL header input");
  }
  if (available_bytes < kPointBatchRecordHeaderSize) {
    return Status::Corruption("point WAL header truncated");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("point WAL block size is zero");
  }

  PointBatchHeader decoded;
  decoded.magic = DecodeFixed32(data);
  decoded.wal_generation = DecodeFixed64(data + 4);
  decoded.record_index = DecodeFixed64(data + 12);
  decoded.record_lba_count = DecodeFixed32(data + 20);
  decoded.record_bytes = DecodeFixed64(data + 24);
  decoded.op_count = DecodeFixed32(data + 32);
  decoded.crc = DecodeFixed32(data + 36);

  if (decoded.magic != kPointBatchRecordMagic) {
    return Status::Corruption("point WAL magic mismatch");
  }
  if (decoded.record_lba_count == 0 || decoded.op_count == 0) {
    return Status::Corruption("point WAL empty record");
  }
  const uint64_t aligned_len =
      static_cast<uint64_t>(decoded.record_lba_count) * block_size;
  if (decoded.record_bytes < kPointBatchRecordHeaderSize ||
      decoded.record_bytes > aligned_len) {
    return Status::Corruption("point WAL record length invalid");
  }
  *header = decoded;
  return Status::OK();
}

Status DecodePointBatchHeader(const char* data, uint64_t available_bytes,
                              uint64_t block_size,
                              PointBatchHeader* header) {
  PointBatchHeader decoded;
  Status status = DecodePointBatchHeaderPrefix(data, available_bytes,
                                               block_size, &decoded);
  if (!status.ok()) {
    return status;
  }
  const uint64_t aligned_len =
      static_cast<uint64_t>(decoded.record_lba_count) * block_size;
  if (aligned_len > available_bytes) {
    return Status::Corruption("point WAL record truncated");
  }
  if (ComputePointBatchCRC(data, decoded.record_bytes) != decoded.crc) {
    return Status::Corruption("point WAL crc mismatch");
  }
  *header = decoded;
  return Status::OK();
}

Status DecodePointBatchNext(const Slice& record, uint64_t* offset,
                            PointOpView* out) {
  if (offset == nullptr || out == nullptr) {
    return Status::InvalidArgument("invalid point WAL decode output");
  }
  if (*offset < kPointBatchRecordHeaderSize || *offset > record.size() ||
      record.size() - *offset < kPointBatchEntryHeaderSize) {
    return Status::Corruption("point WAL entry header truncated");
  }
  const char* entry = record.data() + *offset;
  const uint64_t sequence = DecodeFixed64(entry);
  const uint8_t op_type = static_cast<uint8_t>(entry[8]);
  if (!IsValidPointOpType(op_type)) {
    return Status::Corruption("point WAL entry type invalid");
  }
  const uint32_t key_len = DecodeFixed32(entry + 9);
  const uint32_t value_len = DecodeFixed32(entry + 13);
  if (op_type == static_cast<uint8_t>(NoFDBForegroundOpType::kDelete) &&
      value_len != 0) {
    return Status::Corruption("point WAL delete entry has value");
  }
  const uint64_t entry_size = kPointBatchEntryHeaderSize +
                              static_cast<uint64_t>(key_len) + value_len;
  if (entry_size > record.size() - *offset) {
    return Status::Corruption("point WAL entry truncated");
  }
  const char* payload = entry + kPointBatchEntryHeaderSize;
  out->sequence = sequence;
  out->type = static_cast<NoFDBForegroundOpType>(op_type);
  out->key = Slice(payload, key_len);
  out->value = Slice(payload + key_len, value_len);
  *offset += entry_size;
  return Status::OK();
}

}  // namespace nofdb_wal_record
}  // namespace ROCKSDB_NAMESPACE
