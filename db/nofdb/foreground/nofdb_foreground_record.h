#ifndef NOFDB_FOREGROUND_RECORD_H
#define NOFDB_FOREGROUND_RECORD_H

#include "rocksdb/slice.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBPutRecord {
  Slice key;
  Slice value;
  SequenceNumber sequence = 0;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_RECORD_H
