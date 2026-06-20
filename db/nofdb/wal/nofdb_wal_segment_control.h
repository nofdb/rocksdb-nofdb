#ifndef NOFDB_WAL_SEGMENT_CONTROL_H
#define NOFDB_WAL_SEGMENT_CONTROL_H

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBWALSegmentState : uint32_t {
  kFree = 1,
  kActive = 2,
  kSealed = 3,
};

struct NoFDBWALSegmentControl {
  uint64_t magic = 0;
  uint32_t state = 0;
  uint32_t reserved = 0;
  uint64_t segment_id = 0;
  uint64_t generation = 0;
  uint64_t data_start_offset = 0;
  uint64_t durable_end_offset = 0;
  uint64_t next_record_index = 0;
  uint32_t crc = 0;
};

class NoFDBWALSegmentControlCodec {
 public:
  static constexpr uint64_t kMagic = 0x31474c574244464eULL;  // "NFDBWLG1"
  static constexpr uint64_t kControlBlockSize = 4096;
  static constexpr uint64_t kEncodedSize = 64;

  static Status Encode(const NoFDBWALSegmentControl& control, char* out,
                       uint64_t out_size);
  static Status Decode(const char* data, uint64_t size,
                       NoFDBWALSegmentControl* control);
  static bool IsKnownState(uint32_t state);
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_SEGMENT_CONTROL_H
