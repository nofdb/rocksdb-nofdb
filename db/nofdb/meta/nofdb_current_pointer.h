#ifndef NOFDB_CURRENT_POINTER_H
#define NOFDB_CURRENT_POINTER_H

#include <cstdint>

#include "db/nofdb/meta/nofdb_metadata_record.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_metadata {

Status EncodeCurrentPointerSlot(const NoFDBCurrentPointerRecord& record,
                                uint64_t lba_size, char* out,
                                uint64_t capacity);
Status DecodeCurrentPointerSlot(const char* data, uint64_t available_bytes,
                                uint64_t lba_size,
                                NoFDBCurrentPointerRecord* out);

int CompareCurrentPointerEpoch(const NoFDBCurrentPointerRecord& lhs,
                               const NoFDBCurrentPointerRecord& rhs);

}  // namespace nofdb_metadata
}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_CURRENT_POINTER_H

