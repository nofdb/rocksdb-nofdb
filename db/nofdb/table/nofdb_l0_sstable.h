#ifndef NOFDB_L0_SSTABLE_H
#define NOFDB_L0_SSTABLE_H

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBSSTableBuilder;

struct DeferredFlush 
{
  port::Mutex mutex_;
  port::CondVar new_task_;  // In case deferred is waiting for main
  bool last_;        // Signal that we are done and deferred should be gone
  bool done_;        // Signal that deferred is done
  std::vector<NoFDBSSTableBuilder*> deferred_builds_; // All deferred builders to use for compaction
  uint8_t index_;
  std::vector<SSMetaData>* metas_;
  DeferredFlush() : new_task_(&mutex_), last_(false), done_(false), index_(0), metas_(nullptr) {
    deferred_builds_.clear();
  }
};


class NoFDBL0SSTable : public NoFDBSSTable 
{
public:
  NoFDBL0SSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info, NoFDBSSTableAllocator *sstable_allocator);
  ~NoFDBL0SSTable();

  NoFDBSSTableBuilder* NewBuilder(SSMetaData* meta) override;
  Iterator* NewIterator(const SSMetaData& meta, const Comparator* cmp) override;
  Iterator* NewIteratorForIndexCache(const SSMetaData& meta, const Comparator* cmp) override;
  Status GetNewIterators(const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators) override;
  Status Get(const InternalKeyComparator& icmp, const Slice& key,
             std::string* value, const SSMetaData& meta,
             EntryStatus* entry) override;
  Status FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number, Env* env);
  Status FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number, Env* env, const InternalKeyComparator* icmp, std::vector<SSTableIndexCompressed*>& iterators);
  Status BatchRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, char* data, bool is_complete);
  Status ReadSSTable(Slice* sstable, const SSMetaData& meta) override;
  Status GetReadSSTables(Slice* sstable, const std::vector<SSMetaData*>& sstable_metas);
  Status WriteSSTable(const Slice& content, SSMetaData* meta, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) override;
  Status WriteSSTable(const Slice& content, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) override;
  // Status Recover() override;

  inline NoFDBDiagnostics GetDiagnostics() const override 
  {
    // struct NoFDBDiagnostics diag = {
    //     .name_ = "L0",
    //     .bytes_written_ = log_.GetBytesWritten(),
    //     .append_operations_counter_ = log_.GetAppendOperationsCounter(),
    //     .bytes_read_ = log_.GetBytesRead(),
    //     .read_operations_counter_ = log_.GetReadOperationsCounter(),
    //     .zones_erased_counter_ = log_.GetZonesResetCounter(),
    //     .zones_erased_ = log_.GetZonesReset(),
    //     .append_operations_ = log_.GetAppendOperations()};
    return {};
  }
  
  // Timing
  inline TimingCounter GetFlushPreparePerfCounter() { return flush_prepare_perf_counter_; }
  inline TimingCounter GetFlushMergePerfCounter() { return flush_merge_perf_counter_; }
  inline TimingCounter GetFlushWritePerfCounter() { return flush_write_perf_counter_; }
  inline TimingCounter GetFlushFinishPerfCounter() { return flush_finish_perf_counter_; }

private:
  // friend class NoFDBSSTableManagerInternal;
  static void DeferFlushWrite(void* deferred_flush);
  Status FlushSSTable(NoFDBSSTableBuilder** builder, std::vector<SSMetaData*>& new_metas, std::vector<SSMetaData>& metas, const InternalKeyComparator* icmp = nullptr, std::vector<SSTableIndexCompressed*>* iterators = nullptr);

  uint8_t request_read_queue();
  void release_read_queue(uint8_t reader);

  // light queue inevitable as we can have ONE reader accesssed by ONE thread
  // concurrently.
  port::Mutex mutex_;
  port::CondVar cv_;
  std::array<uint8_t, NoFDBConfig::number_of_concurrent_L0_readers> read_queue_;
  // deferred
  DeferredFlush deferred_;
  // timing
  SystemClock* const clock_;
  TimingCounter flush_prepare_perf_counter_;
  TimingCounter flush_merge_perf_counter_;
  TimingCounter flush_write_perf_counter_;
  TimingCounter flush_finish_perf_counter_;
};

/**
 * @brief To be used for debugging private variables of NoFDBSSTableManager only.
 */
// class NoFDBSSTableManagerInternal {
// public:
// };

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_L0_SSTABLE_H
