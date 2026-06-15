#include "db/nofdb/table/nofdb_sstable.h"

#include <cassert>

namespace ROCKSDB_NAMESPACE {

NoFDBSSTable::NoFDBSSTable(
    const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info,
    NoFDBSSTableAllocator* sstable_allocator)
    : sstable_allocator_(sstable_allocator),
      lba_size_(info.lba_size),
      max_xfer_size_(info.max_size_for_single_append),
      _flush_write_bytes(0),
      _compaction_write_bytes(0) {
  (void)whoami;
  sstable_allocator_->Ref();
}

NoFDBSSTable::~NoFDBSSTable() { sstable_allocator_->Unref(); }

Status NoFDBSSTable::DeleteSSTable(const uint8_t& level,
                                   const SSMetaData& meta) {
  assert(level == meta.level);

  std::pair<uint64_t, uint64_t> to_delete_lba_range;
  to_delete_lba_range.first = meta.LBAInfo.lba_start_;
  to_delete_lba_range.second = meta.LBAInfo.lba_end_;

  return sstable_allocator_->CollectSSTableAddr(level, to_delete_lba_range);
}

}  // namespace ROCKSDB_NAMESPACE
