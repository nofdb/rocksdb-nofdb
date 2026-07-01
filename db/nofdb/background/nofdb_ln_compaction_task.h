#ifndef NOFDB_LN_COMPACTION_TASK_H
#define NOFDB_LN_COMPACTION_TASK_H

#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/dbformat.h"
#include "db/nofdb/background/nofdb_compaction_output.h"
#include "db/nofdb/background/nofdb_compaction_plan.h"
#include "db/nofdb/background/nofdb_compaction_reservation.h"
#include "db/nofdb/background/nofdb_compaction_stream_input.h"
#include "db/nofdb/background/nofdb_compaction_stream_merge.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/nofdb_config_default.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundIO;
class NoFDBBackgroundService;
class NoFDBBackgroundTask;
class NoFDBImpl;

class NoFDBLNReclaimTask {
 public:
  NoFDBLNReclaimTask() = default;
  NoFDBLNReclaimTask(const NoFDBLNReclaimTask&) = delete;
  NoFDBLNReclaimTask& operator=(const NoFDBLNReclaimTask&) = delete;

  void Init(uint32_t worker_id, NoFDBBackgroundService* service);
  bool TryStart();
  bool Advance(NoFDBBackgroundIO* io);
  bool active() const { return state_ != State::kIdle; }
  Status status() const { return status_; }
  void Reset();

 private:
  enum class State : uint8_t {
    kIdle = 0,
    kQueued,
    kReleasePhysicalSlots,
    kReadyToCommit,
    kCommitting,
    kDone,
    kFailed,
  };

  Status SelectReclaimable();
  Status ReleasePhysicalSlots();
  Status SubmitMetadataCommit();
  void Finish(const Status& status);
  void Fail(const Status& status);
  void ResetWorkingState();

  uint32_t worker_id_ = 0;
  NoFDBBackgroundService* service_ = nullptr;
  NoFDBImpl* db_ = nullptr;
  NoFDBBackgroundTask* control_task_ = nullptr;
  State state_ = State::kIdle;
  Status status_;
  std::vector<std::pair<uint8_t, SSMetaData*>> reclaimable_;
  NoFDBVersionEdit edit_;
};

class NoFDBLNCompactionTask {
 public:
  NoFDBLNCompactionTask();
  NoFDBLNCompactionTask(const NoFDBLNCompactionTask&) = delete;
  NoFDBLNCompactionTask& operator=(const NoFDBLNCompactionTask&) = delete;
  ~NoFDBLNCompactionTask();

  void Init(uint32_t worker_id, NoFDBBackgroundService* service);
  bool TryStart(NoFDBBackgroundIO* io);
  bool Advance(NoFDBBackgroundIO* io);
  bool active() const { return state_ != State::kIdle; }
  Status status() const { return status_; }
  void Reset(NoFDBBackgroundIO* io = nullptr);

 private:
  enum class State : uint8_t {
    kIdle = 0,
    kQueued,
    kPreparePlan,
    kPrepareInputs,
    kStartStreams,
    kMergeAndWrite,
    kFinishOutputs,
    kReadyToCommit,
    kCommitting,
    kCommitted,
    kDone,
    kFailed,
  };

  bool ShouldStart() const;
  Status PickAndReservePlan();
  Status PrepareEditAndInputs();
  Status PrepareTrivialMove();
  Status PrepareStreamingInputs();
  Status StartStreams(NoFDBBackgroundIO* io);
  Status AdvanceMergeAndWrite(NoFDBBackgroundIO* io, bool* made_progress);
  Status FinishOutputs(NoFDBBackgroundIO* io, bool* done);
  Status SubmitMetadataCommit();
  Status ApplyPendingLevelTransfers();
  Status MarkInputsDead(bool physical_reclaim);
  Status ShouldDropCurrentEntry(const Slice& key, bool* drop,
                                bool* switch_user_key,
                                std::string* next_user_key,
                                SequenceNumber* next_last_sequence_for_key);
  void CommitDropState(bool switch_user_key, std::string* next_user_key,
                       SequenceNumber next_last_sequence_for_key);
  bool IsBaseLevelForKey(const Slice& user_key);
  void Finish(const Status& status, NoFDBBackgroundIO* io);
  void Fail(const Status& status, NoFDBBackgroundIO* io);
  void ReleaseReservation();
  void ReleaseStreamInputs(NoFDBBackgroundIO* io);
  void DeletePendingIndexes();
  void ResetWorkingState(NoFDBBackgroundIO* io);

  uint32_t worker_id_ = 0;
  NoFDBBackgroundService* service_ = nullptr;
  NoFDBImpl* db_ = nullptr;
  NoFDBBackgroundTask* control_task_ = nullptr;
  State state_ = State::kIdle;
  Status status_;

  NoFDBCompactionPlan plan_;
  NoFDBCompactionReservation reservation_;
  NoFDBVersionEdit edit_;
  std::vector<std::unique_ptr<NoFDBCompactionStreamInput>> stream_inputs_;
  std::vector<NoFDBCompactionStreamInput*> merge_inputs_;
  NoFDBCompactionStreamMergeCursor merge_cursor_;
  NoFDBCompactionOutputWriter output_writer_;
  std::vector<NoFDBCompactionOutputRecord> pending_outputs_;

  size_t next_input_to_start_ = 0;
  bool trivial_move_ = false;
  bool pending_level_transfer_ = false;
  SequenceNumber min_sequence_ = 0;
  std::string current_user_key_;
  bool has_current_user_key_ = false;
  SequenceNumber last_sequence_for_key_ = kMaxSequenceNumber;
  std::array<size_t, NoFDBConfig::level_count> level_ptrs_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_LN_COMPACTION_TASK_H
