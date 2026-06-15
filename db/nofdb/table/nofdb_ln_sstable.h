#ifndef NOFDB_LN_SSTABLE_H
#define NOFDB_LN_SSTABLE_H

#include "db/nofdb/table/nofdb_sstable.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBLNSSTable : public NoFDBSSTable {
 public:
  NoFDBLNSSTable(const node_id_t& whoami,
                 const NOF_LOG_NAMESPACE::DeviceInfo& info,
                 NoFDBSSTableAllocator* sstable_allocator);
  ~NoFDBLNSSTable() override;

  NoFDBDiagnostics GetDiagnostics() const override { return {}; }
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_LN_SSTABLE_H
