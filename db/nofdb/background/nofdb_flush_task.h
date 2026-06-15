#ifndef NOFDB_FLUSH_TASK_H
#define NOFDB_FLUSH_TASK_H

#include <cstdint>
#include <utility>
#include <vector>

#include "db/nofdb/background/nofdb_reclaim_task.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/table/nofdb_sstable_async_io.h"
#include "db/nofdb/table/nofdb_sstable_build_context.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundIO;
class NoFDBBackgroundIOHandle;
class NoFDBBackgroundService;
class NoFDBBackgroundTask;
class NoFDBForegroundOwnerState;
class SSTableIndexCompressed;
struct NoFDBSealedMemtableEpoch;
class NoFDBImpl;

struct NoFDBPendingCacheInstall {
  SSMetaData meta;
  SSTableIndexCompressed* index = nullptr;
};

class NoFDBFlushEpochTask {
 public:
  NoFDBFlushEpochTask();
  NoFDBFlushEpochTask(const NoFDBFlushEpochTask&) = delete;
  NoFDBFlushEpochTask& operator=(const NoFDBFlushEpochTask&) = delete;
  ~NoFDBFlushEpochTask();

  void Init(uint32_t worker_id, NoFDBBackgroundService* service);
  bool TryStart(uint32_t owner_id, NoFDBBackgroundIO* io);
  bool Advance(NoFDBBackgroundIO* io);
  bool active() const { return state_ != State::kIdle; }
  bool owns_owner(uint32_t owner_id) const;
  uint32_t owner_id() const;
  bool needs_l0_space_compaction() const;
  Status status() const { return status_; }
  void Reset();

 private:
  enum class State : uint8_t {
    kIdle = 0,
    kQueued,
    kWaitingForegroundDrain,
    kWaitingL0Space,
    kBuildingSSTable,
    kSubmittingSSTableIO,
    kWaitingSSTableIO,
    kReadyToCommit,
    kCommitting,
    kCommitted,
    kEnqueueWALReclaim,
    kWaitingWALReclaim,
    kDone,
    kFailed,
  };

  Status StartForOwner(NoFDBForegroundOwnerState* owner);
  bool AdvanceActive(NoFDBBackgroundIO* io);
  Status EnsureIterator();
  Status StartNewSSTable(NoFDBBackgroundIO* io);
  Status BuildAndMaybeSubmit(NoFDBBackgroundIO* io);
  Status FinalizeAndSubmitActiveSSTable(NoFDBBackgroundIO* io);
  Status CompleteActiveSSTableIO(NoFDBBackgroundIO* io);
  Status BuildPendingIndexCacheInstall();
  Status SubmitMetadataCommit();
  Status PublishPendingCacheInstalls();
  Status FinishCommittedEpoch();
  bool HasL0Space() const;
  void RequestL0Compaction();
  void ReleaseActiveIO(NoFDBBackgroundIO* io);
  void ReturnActiveLBA();
  void CompleteControlTask(const Status& status);
  void Fail(const Status& status);
  void ReleaseIterator();
  void ResetWorkingState();

  uint32_t worker_id_ = 0;
  NoFDBBackgroundService* service_ = nullptr;
  NoFDBImpl* db_ = nullptr;
  NoFDBBackgroundTask* control_task_ = nullptr;
  NoFDBForegroundOwnerState* owner_ = nullptr;
  NoFDBSealedMemtableEpoch* sealed_ = nullptr;
  InternalIterator* iterator_ = nullptr;
  State state_ = State::kIdle;
  Status status_;

  NoFDBBackgroundIOHandle* active_io_ = nullptr;
  SSMetaData active_meta_;
  NoFDBSSTableBuildContext builder_;
  NoFDBSSTableWriteDescriptor active_desc_;
  std::pair<uint64_t, uint64_t> active_lba_range_{0, 0};
  bool active_lba_allocated_ = false;

  std::vector<SSMetaData> committed_metas_;
  std::vector<NoFDBPendingCacheInstall> pending_cache_installs_;
  NoFDBVersionEdit edit_;
  uint64_t l0_version_no_ = 0;
  bool l0_version_assigned_ = false;
  bool iterator_exhausted_ = false;
  bool compaction_requested_for_space_ = false;
  NoFDBWALReclaimTask reclaim_task_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FLUSH_TASK_H
