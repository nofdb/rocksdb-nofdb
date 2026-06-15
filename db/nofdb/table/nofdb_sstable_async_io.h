#ifndef NOFDB_SSTABLE_ASYNC_IO_H
#define NOFDB_SSTABLE_ASYNC_IO_H

#include <cstdint>

#include "db/nofdb/io/nof_common.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundIOHandle;

struct NoFDBSSTableWriteDescriptor {
  SSMetaData* meta = nullptr;
  char* data = nullptr;
  uint64_t bytes = 0;
  uint64_t lba_start = 0;
  uint64_t lba_end = 0;
  uint64_t lba_offset_blocks = 0;
  NoFIOEngineSource source = NoFIOEngineSource::Unknown;
  NoFDBBackgroundIOHandle* io_handle = nullptr;

  Slice content() const { return Slice(data, bytes); }
  Status Validate(uint64_t lba_size) const;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_ASYNC_IO_H
