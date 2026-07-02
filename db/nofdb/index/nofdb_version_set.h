#ifndef NOFDB_VERSION_SET_H
#define NOFDB_VERSION_SET_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>

#include "db/dbformat.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/meta/nofdb_metadata_record.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "port/port.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

class NoFClient;

namespace ROCKSDB_NAMESPACE {
class NoFDBBackgroundIO;
class NoFDBCompactionPlan;
class NoFDBFlushEpochTask;
class NoFDBL0CompactionTask;
class NoFDBL0ReclaimTask;
class NoFDBLNCompactionTask;
class NoFDBLNReclaimTask;
class NoFDBRecoveryIO;

enum class NoFDBVersionSetAsyncCommitState : uint8_t {
  kFree = 0,
  kWaitMetadataRecord,
  kWaitCurrentPointer,
  kDone,
  kFailed,
};

enum class NoFDBMetadataCommitRecordKind : uint8_t {
  kDelta = 0,
  kCheckpoint,
};

struct NoFDBVersionSetAsyncCommitContext {
  NoFDBVersionSetAsyncCommitState state =
      NoFDBVersionSetAsyncCommitState::kFree;
  NoFDBMetadataCommitRecordKind record_kind =
      NoFDBMetadataCommitRecordKind::kDelta;
  NoFDBVersionEdit* edit = nullptr;
  SpinLock* version_ref_lock = nullptr;
  NoFDBVersion* version = nullptr;
  std::string metadata_record;
  uint64_t pending_metadata_epoch = 0;
  NoFDBManifestAsyncCommitContext manifest_io;
  Status status;

  void Reset();
};

/**
 * @brief Manages the current index and its information; and allows swapping to
 * a new index.
 *
 */
class NoFDBVersionSet {
 public:
  NoFDBVersionSet(const InternalKeyComparator& icmp,
                NoFDBSSTableManager* sst_mgr, NoFDBManifest* manifest,
                const uint64_t lba_size);
  NoFDBVersionSet(const NoFDBVersionSet&) = delete;
  NoFDBVersionSet& operator=(const NoFDBVersionSet&) = delete;
  ~NoFDBVersionSet();

  Status StartAsyncMetadataCommit(NoFDBVersionEdit* edit,
                                  SpinLock* lock_imm_and_version_ref,
                                  NoFDBBackgroundIO* io,
                                  NoFDBVersionSetAsyncCommitContext* ctx);
  Status PollAsyncMetadataCommit(NoFDBBackgroundIO* io,
                                 NoFDBVersionSetAsyncCommitContext* ctx,
                                 bool* done);
  void RecalculateScore();
  Status RemoveObsoleteZones(NoFDBVersionEdit* edit);
  Status InitializeFreshMetadata(
      const NoFDBWALRecoveredState* owner_wal_state = nullptr);
  Status RecoverReadOnly(
      const nofdb_metadata::NoFDBMetadataRecoveredState& state);
  Status EnsureRuntimeIndexForMeta(
      SSMetaData* meta, NoFDBRecoveryIO* reader,
      const std::function<bool()>& should_yield = std::function<bool()>());
  Status RebuildOneRuntimeIndex(
      ::NoFClient* nof_client, uint64_t* rebuilt_count = nullptr,
      const std::function<bool()>& should_yield = std::function<bool()>());
  Status RebuildRuntimeIndexes(::NoFClient* nof_client,
                               uint64_t* rebuilt_count = nullptr,
                               const std::function<bool()>& should_yield =
                                   std::function<bool()>());
  const NoFDBWALRecoveredState& recovered_wal_state() const {
    return recovered_wal_state_;
  }

  Status RemoveObsoleteZonesBySSNumber(const uint64_t ss_number);

  void GetLiveZones(const uint8_t level, std::set<uint64_t>& live);
  void GetSaveDeleteRange(const uint8_t level,
                          std::pair<uint64_t, uint64_t>* range);

  inline NoFDBVersion* current() const { return current_; }
  inline uint64_t LastSequence() const {
    return last_sequence_.load(std::memory_order_acquire);
  }
  inline void SetLastSequence(uint64_t s) {
    uint64_t cur = last_sequence_.load(std::memory_order_acquire);
    while (cur < s &&
           !last_sequence_.compare_exchange_weak(
               cur, s, std::memory_order_acq_rel,
               std::memory_order_acquire)) {
    }
  }
  inline uint64_t AllocateSequenceBlock(uint64_t count) {
    assert(count > 0);
    return last_sequence_.fetch_add(count, std::memory_order_acq_rel) + 1;
  }
  inline uint64_t NewSSNumber() { return ss_number_++; }
  inline uint64_t NewSSNumberL0() { return ss_number_l0_++; }

  inline int NumLevelZones(uint8_t level) const {
    assert(level < NoFDBConfig::level_count);
    return current_->ss_[level].size();
  }
  inline int NumLevelBytes(uint8_t level) const {
    const std::vector<SSMetaData*>& ss = current_->ss_[level];
    int64_t sum = 0;
    for (size_t i = 0; i < ss.size(); i++) {
      sum += ss[i]->LBAInfo.lba_offset_ * lba_size_;
    }
    return sum;
  }

  bool NeedsCompaction() const {
    // printf("Score %f \n", current_->compaction_score_);
    return current_->compaction_score_ >= 1 &&
           current_->compaction_level_ != NoFDBConfig::level_count + 1;
  }

  bool NeedsL0Compaction() const {
    bool needcompaction =
        current_->ss_[0].size() >= NoFDBConfig::ss_compact_treshold[0] ||
        NeedsL0CompactionForce();
    if (!needcompaction) {
      for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
        if (NeedsL0CompactionForceParallel(i)) {
          return true;
        }
      }
    }
    return needcompaction;
  }

  bool ShouldRequestL0IdleCompaction() const {
    if (!NoFDBConfig::enable_l0_idle_compaction || current_ == nullptr) {
      return false;
    }
    if (NeedsL0Compaction()) {
      return false;
    }
    return current_->ss_[0].size() >=
           NoFDBConfig::l0_idle_compaction_min_files;
  }

  bool NeedsL0CompactionForce() const {
    return sstable_manager_->GetFractionFilled(0) /
               NoFDBConfig::ss_compact_treshold_force[0] >=
           1;
  }

  bool NeedsL0CompactionForceParallel(uint8_t parallel_number) const {
    return sstable_manager_->GetFractionFilledL0(parallel_number) /
               NoFDBConfig::ss_compact_treshold_force[0] >=
           1;
  }

  void GetRange(const std::vector<SSMetaData*>& inputs,
                InternalKey* smallest, InternalKey* largest);
  void GetRange2(const std::vector<SSMetaData*>& inputs1,
                 const std::vector<SSMetaData*>& inputs2,
                 InternalKey* smallest, InternalKey* largest);
  void SetupOtherInputs(NoFDBCompaction* c, uint64_t max_lba_c);
  bool OnlyNeedDeletes(uint8_t level);
  Status PickCompactionPlan(uint8_t level, NoFDBCompactionPlan* plan);
  NoFDBCompaction* PickCompaction(uint8_t level, const std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num>& meta_compations, int number);
  // ONLY call on startup or recovery, this is not thread safe and drops current
  // data.
  Status Recover();
  std::string DebugString();

 private:
  class Builder;

  friend class NoFDBVersion;
  friend class NoFDBCompaction;
  friend class NoFDBImpl;
  friend class NoFDBFlushEpochTask;
  friend class NoFDBL0CompactionTask;
  friend class NoFDBL0ReclaimTask;
  friend class NoFDBLNCompactionTask;
  friend class NoFDBLNReclaimTask;

  void AppendVersion(NoFDBVersion* v);
  Status BuildMetadataCheckpointRecord(
      NoFDBVersion* v, uint64_t metadata_epoch,
      const NoFDBWALRecoveredState* owner_wal_state, std::string* record);
  Status BuildMetadataDeltaRecord(NoFDBVersionEdit* edit,
                                  uint64_t previous_epoch,
                                  uint64_t metadata_epoch,
                                  std::string* record);
  Status DecodeMetadataBodyToEdit(const Slice& body, bool checkpoint_body,
                                  NoFDBVersionEdit* edit,
                                  SequenceNumber* last_sequence,
                                  uint64_t* next_ss_number,
                                  uint64_t* next_l0_ss_number,
                                  uint64_t owner_state_epoch,
                                  NoFDBWALRecoveredState* owner_wal_state);
  Status BuildRuntimeIndexForMeta(
      SSMetaData* meta, NoFDBRecoveryIO* reader,
      const std::function<bool()>& should_yield = std::function<bool()>());
  NoFDBVersion dummy_versions_;
  NoFDBVersion* current_;
  const InternalKeyComparator icmp_;
  NoFDBSSTableManager* sstable_manager_;
  NoFDBManifest* manifest_;
  uint64_t lba_size_;
  std::atomic<uint64_t> last_sequence_;
  std::atomic<uint64_t> ss_number_;
  std::atomic<uint64_t> ss_number_l0_;
  bool logged_;
  NoFDBWALRecoveredState recovered_wal_state_;
  uint64_t metadata_delta_count_since_checkpoint_ = 0;

  // Per-level key at which the next compaction at that level should start.
  // Either an empty string, or a valid InternalKey.
  std::array<std::string, NoFDBConfig::level_count> compact_pointer_;
};

class NoFDBVersionSet::Builder {
 public:
  Builder(NoFDBVersionSet* vset, NoFDBVersion* base);
  ~Builder();
  void Apply(const NoFDBVersionEdit* edit);
  void SaveTo(NoFDBVersion* v);
  void MaybeAddZone(NoFDBVersion* v, uint8_t level, SSMetaData* f);

 private:
  // Helper to sort by v->files_[file_number].smallest
  struct BySmallestKey {
    const InternalKeyComparator* internal_comparator;

    bool operator()(SSMetaData* m1, SSMetaData* m2) const {
      int r = internal_comparator->Compare(m1->smallest, m2->smallest);
      if (r != 0) {
        return (r < 0);
      } else {
        // Break ties by file number
        return (m1->version_no < m2->version_no);
      }
    }
  };

  typedef std::set<SSMetaData*, BySmallestKey> ZoneSet;
  struct LevelState {
    std::set<uint64_t> deleted_ss;
    ZoneSet* added_ss;
    std::vector<SSMetaData*> deleted_ss_pers;
    std::set<uint64_t> removed_deleted_ss;
  };

  std::pair<uint64_t, uint64_t> ss_deleted_range_;
  Slice fragmented_data_;

  NoFDBVersionSet* vset_;
  NoFDBVersion* base_;
  std::array<LevelState, NoFDBConfig::level_count> levels_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_VERSION_SET_H
