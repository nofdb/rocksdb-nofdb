#include "db/nofdb/table/nofdb_l0_sstable.h"

namespace ROCKSDB_NAMESPACE {

NoFDBL0SSTable::NoFDBL0SSTable(
    const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info,
    NoFDBSSTableAllocator* sstable_allocator)
    : NoFDBSSTable(whoami, info, sstable_allocator) {}

NoFDBL0SSTable::~NoFDBL0SSTable() = default;

}  // namespace ROCKSDB_NAMESPACE
