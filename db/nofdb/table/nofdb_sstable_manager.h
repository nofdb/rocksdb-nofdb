#ifndef NOFDB_SSTABLE_MANAGER_H
#define NOFDB_SSTABLE_MANAGER_H

#include <array>
#include <optional>
#include <string>
#include <vector>

#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_l0_sstable.h"
#include "db/nofdb/table/nofdb_ln_sstable.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "rocksdb/comparator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBSSTableManager : public RefCounter {
 public:
  static std::optional<NoFDBSSTableManager*> NewNoFDBSSTableManager(
      const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info);
  static size_t FindSSTableIndex(const Comparator* cmp,
                                 const std::vector<SSMetaData*>& ss,
                                 const Slice& key);
  static size_t FindSSTableIndexByUserKey(const Comparator* cmp,
                                          const std::vector<SSMetaData*>& ss,
                                          const Slice& user_key);
  ~NoFDBSSTableManager();

  Status InitManager();

  NoFDBSSTableAllocator* GetSSTableAllocator();

  Status Recover(const std::string& recovery_data,
                 const uint64_t* level_used_block_nums);
  std::string GetRecoveryData();

  double GetFractionFilled(const uint8_t level) const;
  bool EnoughSpaceAvailable(const uint8_t level, const Slice& slice) const;

  NoFDBL0SSTable* GetL0SSTable(uint8_t parallel_number) const;
  Status DeleteL0Table(const std::vector<SSMetaData*>& metas_to_delete,
                       std::vector<SSMetaData*>& remaining_metas) const;
  double GetFractionFilledL0(const uint8_t parallel_number) const;
  uint64_t SpaceRemainingL0(uint8_t parallel_number) const;
  uint64_t SpaceRemainingInBytesL0(uint8_t parallel_number) const;

  Status DeleteLNTable(const uint8_t level, const SSMetaData& meta) const;
  uint64_t SpaceRemainingLN(const uint8_t& level) const;
  uint64_t SpaceRemainingInBytesLN(const uint8_t& level) const;

  void* AllocateSPDKDMAZmalloc(size_t size, size_t align, uint64_t* unused);
  void CollectSPDKDMA(void* buf);

  uint64_t GetBytesInLevel(const std::vector<SSMetaData*>& metas);
  std::vector<NoFDBDiagnostics> IODiagnostics();
  std::string LayoutDivisionString();
  TimingCounter GetFlushPreparePerfCounter();
  TimingCounter GetFlushMergePerfCounter();
  TimingCounter GetFlushWritePerfCounter();
  TimingCounter GetFlushFinishPerfCounter();

  uint64_t GetFlushWriteBytes() {
    uint64_t all_flush_write_bytes = 0;
    for (uint64_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      all_flush_write_bytes += sstable_level_[i]->GetFlushWriteBytes();
    }
    return all_flush_write_bytes;
  }

  uint64_t GetCompactionWriteBytes() {
    return sstable_level_[NoFDBConfig::lower_concurrency]
        ->GetCompactionWriteBytes();
  }

 private:
  NoFDBSSTableManager(const node_id_t& whoami,
                      const NOF_LOG_NAMESPACE::DeviceInfo& info);

  std::array<NoFDBSSTable*, 1 + NoFDBConfig::lower_concurrency> sstable_level_;
  NoFDBSSTableAllocator* sstable_allocator_;
  node_id_t whoami_;
  NOF_LOG_NAMESPACE::DeviceInfo device_info_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_MANAGER_H
