#include "db/nofdb/table/nofdb_ln_sstable.h"

namespace ROCKSDB_NAMESPACE {

NoFDBLNSSTable::NoFDBLNSSTable(
    const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info,
    NoFDBSSTableAllocator* sstable_allocator)
    : NoFDBSSTable(whoami, info, sstable_allocator) {}

NoFDBLNSSTable::~NoFDBLNSSTable() = default;

}  // namespace ROCKSDB_NAMESPACE
