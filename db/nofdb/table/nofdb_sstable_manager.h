#ifndef NOFDB_SSTABLE_MANAGER_H
#define NOFDB_SSTABLE_MANAGER_H

#include <optional>
#include <boost/lockfree/queue.hpp>

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_l0_sstable.h"
#include "db/nofdb/table/nofdb_ln_sstable.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/space/nof_log_common.h"


namespace ROCKSDB_NAMESPACE {
    
// class NoFDBSSTableManagerInternal;
// class NoFDBSSTable;

class NoFDBSSTableManager : public RefCounter 
{
public:
  static std::optional<NoFDBSSTableManager*> NewNoFDBSSTableManager(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info);
  static size_t FindSSTableIndex(const Comparator* cmp,
                                 const std::vector<SSMetaData*>& ss,
                                 const Slice& key);
  ~NoFDBSSTableManager();

  Status InitManager();

  NoFDBSSTableAllocator* GetSSTableAllocator();

  // Reading
  Status Get(const uint8_t level, const InternalKeyComparator& icmp,
             const Slice& key, std::string* value, const SSMetaData& meta,
             EntryStatus* entry) const;
  Iterator* NewIterator(const uint8_t level, const SSMetaData& meta, const Comparator* cmp) const;
  Iterator* NewIteratorForIndexCache(const uint8_t level, const SSMetaData& meta, const Comparator* cmp) const;
  Status MergeGetNewIterator(const uint8_t level, const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators) const;
 
  // Used for persistency
  Status Recover(const std::string& recovery_data, const uint64_t* level_used_block_nums);
  std::string GetRecoveryData();
  
  // Compaction
  NoFDBSSTableBuilder* NewNoFDBSSTableBuilder(const uint8_t level, SSMetaData* meta) const;
  Status CopySSTable(const uint8_t level1, const uint8_t level2,
                     const SSMetaData& meta,
                     SSMetaData* new_meta) const;
  // check current usage
  double GetFractionFilled(const uint8_t level) const;
  bool EnoughSpaceAvailable(const uint8_t level, const Slice& slice) const;

  // L0 specific
  NoFDBL0SSTable* GetL0SSTable(uint8_t parallel_number) const;
  Status FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number, Env* env) const;
  Status FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number, Env* env, const InternalKeyComparator* icmp, std::vector<SSTableIndexCompressed*>& iterators) const;
  Status DeleteL0Table(const std::vector<SSMetaData*>& metas_to_delete,
                       std::vector<SSMetaData*>& remaining_metas) const;
  double GetFractionFilledL0(const uint8_t parallel_number) const;
  /** @brief return the number of logical blocks */
  uint64_t SpaceRemainingL0(uint8_t parallel_number) const;
  uint64_t SpaceRemainingInBytesL0(uint8_t parallel_number) const;
  
  // LN specific
  Iterator* GetLNIterator(const Slice& file_value,
                                       const Comparator* cmp);
  Status DeleteLNTable(const uint8_t level, const SSMetaData& meta) const;
  /** @brief return the number of logical blocks */
  uint64_t SpaceRemainingLN(const uint8_t& level) const;
  uint64_t SpaceRemainingInBytesLN(const uint8_t& level) const;

  // allocator spdk interface
  void *AllocateSPDKDMAZmalloc(size_t size, size_t align, uint64_t *unused);
  void CollectSPDKDMA(void *buf);
  
  // util
  /** @brief get size of sstables according to given metadatas, in bytes */
  uint64_t GetBytesInLevel(const std::vector<SSMetaData*>& metas);
  std::vector<NoFDBDiagnostics> IODiagnostics();
  /** @brief print sstable information */
  std::string LayoutDivisionString();
  TimingCounter GetFlushPreparePerfCounter();
  TimingCounter GetFlushMergePerfCounter();
  TimingCounter GetFlushWritePerfCounter();
  TimingCounter GetFlushFinishPerfCounter();

  uint64_t GetFlushWriteBytes(){
    uint64_t all_flush_write_bytes = 0;
    for(uint64_t i = 0; i < NoFDBConfig::lower_concurrency; i++){
      all_flush_write_bytes = all_flush_write_bytes + this->sstable_level_[i]->GetFlushWriteBytes();
    }
    return all_flush_write_bytes;
  }
  uint64_t GetCompactionWriteBytes(){
    return this->sstable_level_[NoFDBConfig::lower_concurrency]->GetCompactionWriteBytes();
  }

private:

  NoFDBSSTableManager(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info);

   // Reads
   Status ReadSSTable(const uint8_t level, Slice* sstable,
                     const SSMetaData& meta) const;
  
  /** 
   * 这里应该只是一个接口，用来调用不同 level 的 SSTable 的接口；
   * 为了与上层接口同步，仍然保持多个 L0 接口。
   */
  std::array<NoFDBSSTable*, 1 + NoFDBConfig::lower_concurrency> sstable_level_;

  // allocator instance
  NoFDBSSTableAllocator* sstable_allocator_;
  
  // reserved
  node_id_t whoami_;
  NOF_LOG_NAMESPACE::DeviceInfo device_info_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_MANAGER_H
