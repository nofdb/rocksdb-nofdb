#include "db/nofdb/table/nofdb_sstable_async_io.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBSSTableWriteDescriptor::Validate(uint64_t lba_size) const {
  if (meta == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable descriptor meta is null");
  }
  if (data == nullptr || bytes == 0) {
    return Status::InvalidArgument("NoFDB SSTable descriptor data is empty");
  }
  if (lba_size == 0 || bytes % lba_size != 0) {
    return Status::InvalidArgument("NoFDB SSTable descriptor is not aligned");
  }
  if (lba_end < lba_start) {
    return Status::InvalidArgument("NoFDB SSTable descriptor LBA range invalid");
  }
  if (lba_offset_blocks != bytes / lba_size) {
    return Status::InvalidArgument("NoFDB SSTable descriptor LBA offset mismatch");
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
