#ifndef NOFDB_COMPACTION_H
#define NOFDB_COMPACTION_H

#include "db/dbformat.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct DeferredLNCompaction {
  port::Mutex mutex_;
  port::CondVar new_task_;  // In case deferred is waiting for main
  bool last_{false};        // Signal that we are done and deferred should be gone
  bool done_{false};        // Signal that deferred is done
  std::vector<NoFDBSSTableBuilder*> deferred_builds_; // All deferred builders to use for compaction
  uint8_t index_{0};
  uint8_t level_{0};
  NoFDBVersionEdit* edit_{nullptr};
  DeferredLNCompaction() : new_task_(&mutex_) {}
};

class NoFDBCompaction {
public:
  NoFDBCompaction(NoFDBVersionSet* vset, uint8_t first_level, Env* env);
  ~NoFDBCompaction();

  // BG Thread coordination
  bool HasOverlapWithOtherCompaction(std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num>& compaction_metas, int number);

  // Compaction information
  void GetCompactionTargets(std::vector<SSMetaData*>* metas);
  inline bool IsBusy() const { return busy_; }

  // Trivial ops
  bool IsTrivialMove() const;
  Status DoTrivialMove(NoFDBVersionEdit* edit);

  // Compactions
  void MarkCompactedTablesAsDead(NoFDBVersionEdit* edit);
  Status DoCompaction(NoFDBVersionEdit* edit);

  // Diag
  inline TimingCounter GetCompactionSetupPerfCounter() { return compaction_setup_perf_counter_; }
  inline TimingCounter GetCompactionKMergePerfCounter() { return compaction_k_merge_perf_counter_; }
  inline TimingCounter GetCompactionFlushPerfCounter() { return compaction_flush_perf_counter_; }
  inline TimingCounter GetCompactionBreakdownPerfCounter() { return compaction_breakdown_perf_counter_; }

private:
  friend class NoFDBVersionSet;

  // Compaction
  static Iterator* GetLNIterator(void* arg, const Slice& file_value,
                                 const Comparator* cmp);
  Iterator* MakeCompactionIterator();
  Status FlushSSTable(NoFDBSSTableBuilder** builder, NoFDBVersionEdit* edit_, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit);
  static void DeferCompactionWrite(void* deferred_compaction);

  // helpers
  bool IsBaseLevelForKey(const Slice& user_key);

  // Meta
  uint8_t first_level_;
  uint64_t max_lba_count_;
  // References
  NoFDBVersionSet* vset_;
  NoFDBVersion* version_;
  NoFDBVersionEdit edit_;
  // Target
  std::array<std::vector<SSMetaData*>, 2U> targets_;
  size_t level_ptrs_[NoFDBConfig::level_count];

  std::vector<SSMetaData*> grandparents_;
  bool busy_;

  // diag
  SystemClock* const clock_;
  TimingCounter compaction_setup_perf_counter_;
  TimingCounter compaction_k_merge_perf_counter_;
  TimingCounter compaction_flush_perf_counter_;
  TimingCounter compaction_breakdown_perf_counter_;

  // Deferred
  Env* env_;
  DeferredLNCompaction deferred_;
  std::vector<SSMetaData*> metas_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_COMPACTION_H
