#include "db/nofdb/read/nofdb_read_value_io.h"

#include <algorithm>
#include <limits>

namespace ROCKSDB_NAMESPACE {

bool NoFDBPrepareAlignedValueRead(const NoFDBReadValueLocation& location,
                                  uint64_t lba_size, uint32_t min_read_size,
                                  NoFDBAlignedReadRange* range) {
  if (range == nullptr || lba_size == 0 || location.value_length == 0) {
    return false;
  }

  const uint64_t value_offset_in_buffer = location.value_offset % lba_size;
  const uint64_t length_to_read =
      value_offset_in_buffer + location.value_length;
  uint64_t aligned_size = std::max<uint64_t>(min_read_size, length_to_read);
  aligned_size = ((aligned_size + lba_size - 1) / lba_size) * lba_size;
  if (aligned_size > std::numeric_limits<uint32_t>::max() ||
      value_offset_in_buffer > std::numeric_limits<uint32_t>::max()) {
    return false;
  }

  range->aligned_offset = (location.value_offset / lba_size) * lba_size;
  range->aligned_size = static_cast<uint32_t>(aligned_size);
  range->value_offset_in_buffer =
      static_cast<uint32_t>(value_offset_in_buffer);
  range->value_length = location.value_length;
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
