#ifndef NOFDB_SSTABLE_READER_H
#define NOFDB_SSTABLE_READER_H

#include "db/nofdb/table/nofdb_sstable.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

namespace NoFDBEncoding {

extern const char* DecodeEncodedEntry(const char* p, const char* limit,
                                      uint32_t* shared, uint32_t* non_shared,
                                      uint32_t* value_length);

extern void ParseNextNonEncoded(char** src, Slice* key, Slice* value);

}  // namespace NoFDBEncoding

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_READER_H
