#ifndef NOFDB_READ_VALUE_IO_H
#define NOFDB_READ_VALUE_IO_H

#include <cstddef>
#include <cstdint>

#include "db/nofdb/read/nofdb_read_plan.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBAlignedReadRange {
  uint64_t aligned_offset = 0;
  uint32_t aligned_size = 0;
  uint32_t value_offset_in_buffer = 0;
  uint32_t value_length = 0;
};

bool NoFDBPrepareAlignedValueRead(const NoFDBReadValueLocation& location,
                                  uint64_t lba_size, uint32_t min_read_size,
                                  NoFDBAlignedReadRange* range);

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_READ_VALUE_IO_H
