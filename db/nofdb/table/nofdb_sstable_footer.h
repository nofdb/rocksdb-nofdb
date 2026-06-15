#ifndef NOFDB_SSTABLE_FOOTER_H
#define NOFDB_SSTABLE_FOOTER_H

#include <cstdint>

#include "db/nofdb/table/nofdb_sstable_format.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBSSTableFooter {
  uint64_t total_size = 0;
  uint64_t body_size = 0;
  uint64_t restart_count = 0;
  uint64_t restart_array_offset = 0;
  uint64_t kv_count = 0;
  NoFDBSSTableFormatVersion version =
      NoFDBSSTableFormatVersion::kTailIndexV2;
};

class NoFDBSSTableFooterCodec {
 public:
  static Status DecodeFromTailBlock(const char* tail_block,
                                    uint64_t tail_block_size,
                                    uint64_t table_aligned_size,
                                    NoFDBSSTableFooter* footer);
  static Status Validate(const NoFDBSSTableFooter& footer,
                         uint64_t table_aligned_size);
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_FOOTER_H
