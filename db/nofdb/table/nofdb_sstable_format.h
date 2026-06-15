#ifndef NOFDB_SSTABLE_FORMAT_H
#define NOFDB_SSTABLE_FORMAT_H

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBSSTableFormatVersion : uint64_t {
  kTailIndexV2 = 2,
};

enum class NoFDBSSTableBufferOwner : uint8_t {
  kNone = 0,
  kDeleteArray,
  kSpdkDma,
};

struct NoFDBSSTableView {
  char* data = nullptr;
  uint64_t total_size = 0;
  uint64_t body_offset = 0;
  uint64_t body_size = 0;
  uint64_t restart_count = 0;
  uint64_t restart_array_offset = 0;
  uint64_t kv_count = 0;
  NoFDBSSTableFormatVersion version =
      NoFDBSSTableFormatVersion::kTailIndexV2;
  NoFDBSSTableBufferOwner owner = NoFDBSSTableBufferOwner::kNone;

  char* body_data() const { return data + body_offset; }
  char* restart_array_data() const { return data + restart_array_offset; }
};

class NoFDBSSTableFormat {
 public:
  static constexpr uint64_t kFooterSize = 64;
  static constexpr uint64_t kMagic = 0x324453534244464eULL;  // "NFDBSSD2"

  static uint64_t PaddedSize(uint64_t bytes, uint64_t alignment);

  static Status Decode(char* data, uint64_t bytes, NoFDBSSTableView* view,
                       NoFDBSSTableBufferOwner owner =
                           NoFDBSSTableBufferOwner::kNone);
  static uint64_t RestartPoint(const NoFDBSSTableView& view, uint64_t index);
  static Status EncodeFooter(char* data, uint64_t total_size,
                             uint64_t body_size, uint64_t restart_count,
                             uint64_t restart_array_offset,
                             uint64_t kv_count);
  static void ReleaseOwnedBuffer(NoFDBSSTableView* view);
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_FORMAT_H
