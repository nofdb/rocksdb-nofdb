#ifndef NOFDB_FOREGROUND_RECORD_H
#define NOFDB_FOREGROUND_RECORD_H

#include <cstdint>

#include "rocksdb/slice.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBForegroundOpType : uint8_t {
  kPut = 1,
  kDelete = 2,
};

struct NoFDBForegroundOpRecord {
  NoFDBForegroundOpType type = NoFDBForegroundOpType::kPut;
  Slice key;
  Slice value;
  SequenceNumber sequence = 0;
};

using NoFDBPutRecord = NoFDBForegroundOpRecord;

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_RECORD_H
