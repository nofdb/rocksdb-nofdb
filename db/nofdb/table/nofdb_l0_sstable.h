#ifndef NOFDB_L0_SSTABLE_H
#define NOFDB_L0_SSTABLE_H

#include "db/nofdb/table/nofdb_sstable.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBL0SSTable : public NoFDBSSTable {
 public:
  NoFDBL0SSTable(const node_id_t& whoami,
                 const NOF_LOG_NAMESPACE::DeviceInfo& info,
                 NoFDBSSTableAllocator* sstable_allocator);
  ~NoFDBL0SSTable() override;

  NoFDBDiagnostics GetDiagnostics() const override { return {}; }

  TimingCounter GetFlushPreparePerfCounter() { return flush_prepare_perf_counter_; }
  TimingCounter GetFlushMergePerfCounter() { return flush_merge_perf_counter_; }
  TimingCounter GetFlushWritePerfCounter() { return flush_write_perf_counter_; }
  TimingCounter GetFlushFinishPerfCounter() { return flush_finish_perf_counter_; }

 private:
  TimingCounter flush_prepare_perf_counter_;
  TimingCounter flush_merge_perf_counter_;
  TimingCounter flush_write_perf_counter_;
  TimingCounter flush_finish_perf_counter_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_L0_SSTABLE_H
