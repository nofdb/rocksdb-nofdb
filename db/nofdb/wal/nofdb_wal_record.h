#ifndef NOFDB_WAL_RECORD_H
#define NOFDB_WAL_RECORD_H

#include <cstdint>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_wal_record {

constexpr uint32_t kPointBatchRecordMagic = 0x31524c57;  // WLR1.
constexpr uint32_t kPointBatchRecordHeaderSize = 4 + 8 + 8 + 4 + 8 + 4 + 4;
constexpr uint32_t kPointBatchEntryHeaderSize = 8 + 1 + 4 + 4;

struct PointBatchHeader {
  uint32_t magic = 0;
  uint64_t wal_generation = 0;
  uint64_t record_index = 0;
  uint32_t record_lba_count = 0;
  uint64_t record_bytes = 0;
  uint32_t op_count = 0;
  uint32_t crc = 0;
};

struct PointOpView {
  uint64_t sequence = 0;
  NoFDBForegroundOpType type = NoFDBForegroundOpType::kPut;
  Slice key;
  Slice value;
};

uint64_t Align(uint64_t size, uint64_t block_size);

Status PointBatchBodySize(const NoFDBPutRecord* records,
                          uint32_t record_count, uint64_t* body_size);

Status PointBatchWALSize(const NoFDBPutRecord* records, uint32_t record_count,
                         uint64_t block_size, uint64_t* logical_len,
                         uint64_t* aligned_len);

Status EncodePointBatchWALRecord(char* out, uint64_t capacity,
                                 uint64_t block_size,
                                 uint64_t wal_generation,
                                 uint64_t record_index,
                                 const NoFDBPutRecord* records,
                                 uint32_t record_count,
                                 uint64_t* logical_len,
                                 uint64_t* aligned_len);

Status DecodePointBatchHeader(const char* data, uint64_t available_bytes,
                              uint64_t block_size,
                              PointBatchHeader* header);
Status DecodePointBatchHeaderPrefix(const char* data, uint64_t available_bytes,
                                    uint64_t block_size,
                                    PointBatchHeader* header);

Status DecodePointBatchNext(const Slice& record, uint64_t* offset,
                            PointOpView* out);

bool IsValidPointOpType(uint8_t type);

}  // namespace nofdb_wal_record
}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_RECORD_H
