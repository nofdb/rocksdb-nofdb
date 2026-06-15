#ifndef NOFDB_SSTABLE_READER_H
#define NOFDB_SSTABLE_READER_H

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

namespace NoFDBEncoding {

extern const char* DecodeEncodedEntry(const char* p, const char* limit,
                                      uint32_t* shared, uint32_t* non_shared,
                                      uint32_t* value_length);

}  // namespace NoFDBEncoding

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_READER_H
