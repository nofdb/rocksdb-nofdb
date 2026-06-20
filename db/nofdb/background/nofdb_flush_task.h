#ifndef NOFDB_FLUSH_TASK_H
#define NOFDB_FLUSH_TASK_H

#include <cstdint>
#include <deque>
#include <memory>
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
struct NoFDBBackgroundTask;
struct NoFDBForegroundOwnerState;
class SSTableIndexCompressed;
struct NoFDBSealedMemtableEpoch;
class NoFDBImpl;
struct NoFDBFlushEpochContext;

struct NoFDBFlushSSTableSlot {
  NoFDBFlushEpochContext* epoch = nullptr;
  NoFDBBackgroundIOHandle* io = nullptr;
  SSMetaData meta;
  NoFDBSSTableBuildContext builder;
  NoFDBSSTableWriteDescriptor desc;
  std::pair<uint64_t, uint64_t> lba_range{0, 0};
  uint64_t submit_time_us = 0;
  uint64_t complete_time_us = 0;
  bool lba_allocated = false;
  bool valid = false;
};

struct NoFDBPendingWALReclaim {
  NoFDBBackgroundTask* control_task = nullptr;
  uint64_t epoch_id = 0;
  bool started = false;
};

struct NoFDBFlushEpochContext {
  NoFDBBackgroundTask* control_task = nullptr;
  NoFDBSealedMemtableEpoch* sealed = nullptr;
  InternalIterator* iterator = nullptr;
  std::vector<SSMetaData> committed_metas;
  std::unique_ptr<NoFDBVersionEdit> edit;
  uint64_t l0_version_no = 0;
  uint64_t mem_epoch_id = 0;
  uint64_t last_sst_io_complete_time_us = 0;
  bool l0_version_assigned = false;
  bool iterator_exhausted = false;
  bool sst_io_done = false;
  bool metadata_submitted = false;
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
  Status status() const { return status_; }
  void Reset();

 private:
  enum class State : uint8_t {
    kIdle = 0,
    kActive,
    kFailed,
  };

  Status StartForOwner(NoFDBForegroundOwnerState* owner);
  bool AdvanceActive(NoFDBBackgroundIO* io);
  Status AdmitEpochs();
  Status AdmitOneEpoch(uint32_t offset);
  Status EnsureIterator(NoFDBFlushEpochContext* epoch);
  Status AdvanceFlushPipeline(NoFDBBackgroundIO* io);
  NoFDBFlushEpochContext* FindBuildableEpoch();
  Status StartBuildSlot(NoFDBBackgroundIO* io, NoFDBFlushEpochContext* epoch);
  Status BuildReadySSTableIfPossible(NoFDBBackgroundIO* io);
  Status FinalizeBuildSlot();
  Status SubmitReadySSTable(NoFDBBackgroundIO* io);
  Status CompleteInflightSSTableIO(NoFDBBackgroundIO* io);
  bool HasPendingSSTableForEpoch(
      const NoFDBFlushEpochContext* epoch) const;
  void UpdateCompletedEpochs();
  Status AdvancePostPipeline(NoFDBBackgroundIO* io);
  Status AdvanceFrontPostEpoch();
  Status AdvanceReclaimPipeline(NoFDBBackgroundIO* io);
  Status BuildRuntimeIndexForSlot(NoFDBFlushSSTableSlot* slot);
  Status SubmitMetadataCommit(NoFDBFlushEpochContext* epoch);
  Status FinishCommittedEpoch(NoFDBFlushEpochContext* epoch);
  void ReleaseSlotIO(NoFDBBackgroundIO* io, NoFDBFlushSSTableSlot* slot);
  void ReturnSlotLBA(NoFDBFlushSSTableSlot* slot);
  void ResetSlot(NoFDBBackgroundIO* io, NoFDBFlushSSTableSlot* slot);
  void CompleteControlTask(NoFDBBackgroundTask** task, const Status& status);
  void ReleaseEpochResources(NoFDBFlushEpochContext* epoch);
  void Fail(const Status& status);
  void ResetWorkingState();
  bool PipelineDrained() const;

  uint32_t worker_id_ = 0;
  NoFDBBackgroundService* service_ = nullptr;
  NoFDBImpl* db_ = nullptr;
  NoFDBForegroundOwnerState* owner_ = nullptr;
  NoFDBBackgroundIO* io_owner_ = nullptr;
  State state_ = State::kIdle;
  Status status_;

  NoFDBFlushSSTableSlot build_slot_;
  std::deque<NoFDBFlushSSTableSlot> ready_slots_;
  NoFDBFlushSSTableSlot inflight_slot_;

  std::deque<NoFDBFlushEpochContext> epochs_;
  std::deque<NoFDBPendingWALReclaim> pending_reclaims_;
  uint64_t last_sst_complete_time_us_ = 0;
  NoFDBWALReclaimTask reclaim_task_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FLUSH_TASK_H
