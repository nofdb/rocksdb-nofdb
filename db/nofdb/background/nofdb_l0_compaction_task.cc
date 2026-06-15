#include "db/nofdb/background/nofdb_l0_compaction_task.h"

#include <algorithm>
#include <set>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_index_cache.h"
#include "db/nofdb/table/nofdb_sstable_index_cache.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

void NoFDBL0ReclaimTask::Init(uint32_t worker_id,
                              NoFDBBackgroundService* service) {
  worker_id_ = worker_id;
  service_ = service;
}

bool NoFDBL0ReclaimTask::TryStart() {
  if (active() || service_ == nullptr || !service_->IsMainWorker(worker_id_)) {
    return false;
  }
  db_ = service_->db();
  if (db_ == nullptr || db_->versions_ == nullptr ||
      db_->ss_manager_ == nullptr) {
    db_ = nullptr;
    return false;
  }

  Status s = SelectReclaimable();
  if (!s.ok()) {
    if (!s.IsBusy()) {
      service_->SetFatalError(s);
    }
    db_ = nullptr;
    return false;
  }
  if (reclaimable_.empty()) {
    db_ = nullptr;
    return false;
  }

  NoFDBBackgroundTask* task = nullptr;
  s = service_->AllocateTask(NoFDBBackgroundTaskKind::kL0Reclaim,
                             NoFDBBackgroundTaskPriority::kUrgent, &task);
  if (!s.ok()) {
    if (!s.IsBusy()) {
      service_->SetFatalError(s);
    }
    ResetWorkingState();
    db_ = nullptr;
    return false;
  }

  task->assigned_worker = worker_id_;
  task->state = NoFDBBackgroundTaskState::kRunning;
  control_task_ = task;
  status_ = Status::OK();
  state_ = State::kQueued;
  return true;
}

Status NoFDBL0ReclaimTask::SelectReclaimable() {
  reclaimable_.clear();
  if (db_ == nullptr || db_->versions_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 reclaim selection state");
  }

  MutexLock lock(&db_->mutex_);
  if (db_->bg_error_.ok() == false || db_->shutdown_) {
    return Status::Busy("NoFDB L0 reclaim blocked by DB shutdown/error");
  }

  std::set<uint64_t> live_zones;
  db_->versions_->GetLiveZones(0, live_zones);
  for (SSMetaData* meta : db_->versions_->current_->ss_d_[0]) {
    if (meta != nullptr && live_zones.count(meta->version_no) == 0) {
      reclaimable_.push_back(meta);
    }
  }
  std::sort(reclaimable_.begin(), reclaimable_.end(),
            [](const SSMetaData* a, const SSMetaData* b) {
              return a->version_no < b->version_no;
            });
  return Status::OK();
}

bool NoFDBL0ReclaimTask::Advance(NoFDBBackgroundIO* io) {
  (void)io;
  if (state_ == State::kIdle || state_ == State::kDone ||
      state_ == State::kFailed) {
    return false;
  }
  if (service_ == nullptr || db_ == nullptr || control_task_ == nullptr) {
    Fail(Status::InvalidArgument("invalid NoFDB L0 reclaim task state"));
    return true;
  }

  switch (state_) {
    case State::kIdle:
    case State::kDone:
    case State::kFailed:
      return false;

    case State::kQueued:
      state_ = State::kReleasePhysicalSlots;
      return true;

    case State::kReleasePhysicalSlots: {
      Status s = ReleasePhysicalSlots();
      if (!s.ok()) {
        Fail(s);
      }
      return true;
    }

    case State::kReadyToCommit: {
      Status s = SubmitMetadataCommit();
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s);
      }
      return true;
    }

    case State::kCommitting:
      if (control_task_->state == NoFDBBackgroundTaskState::kDone) {
        Finish(Status::OK());
        return true;
      }
      if (control_task_->state == NoFDBBackgroundTaskState::kFailed) {
        Fail(control_task_->status);
        return true;
      }
      return false;
  }
  return false;
}

Status NoFDBL0ReclaimTask::ReleasePhysicalSlots() {
  if (db_ == nullptr || db_->ss_manager_ == nullptr ||
      db_->versions_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 reclaim release state");
  }
  if (reclaimable_.empty()) {
    state_ = State::kDone;
    return Status::OK();
  }

  std::vector<SSMetaData*> remaining_unused;
  Status s = db_->ss_manager_->DeleteL0Table(reclaimable_, remaining_unused);
  if (!s.ok()) {
    return s;
  }

  edit_.Clear();
  for (SSMetaData* meta : reclaimable_) {
    if (meta == nullptr) {
      continue;
    }
    s = db_->versions_->RemoveIndexCacheBySSNumber(meta->version_no);
    if (!s.ok()) {
      return s;
    }
    edit_.RemoveDeletedSSTable(0, *meta);
  }
  state_ = State::kReadyToCommit;
  return Status::OK();
}

Status NoFDBL0ReclaimTask::SubmitMetadataCommit() {
  Status s = db_->CaptureOwnerWALStateForMetadata(&edit_);
  if (!s.ok()) {
    return s;
  }
  NoFDBBackgroundTask* commit_task = nullptr;
  s = service_->AllocateTask(NoFDBBackgroundTaskKind::kMetadataCommit,
                             NoFDBBackgroundTaskPriority::kUrgent,
                             &commit_task);
  if (!s.ok()) {
    return s;
  }
  commit_task->assigned_worker = worker_id_;
  commit_task->commit.versions = db_->versions_;
  commit_task->commit.edit = &edit_;
  commit_task->commit.version_ref_lock = db_->_lock_imm_and_version_ref;
  commit_task->commit.owner_task = control_task_;
  commit_task->commit.source_kind = NoFDBBackgroundTaskKind::kL0Reclaim;
  s = service_->SubmitMetadataCommit(worker_id_, commit_task);
  if (!s.ok()) {
    service_->CompleteTask(commit_task, s);
    return s;
  }
  control_task_->state = NoFDBBackgroundTaskState::kWaitingCommit;
  state_ = State::kCommitting;
  return Status::OK();
}

void NoFDBL0ReclaimTask::Finish(const Status& status) {
  status_ = status;
  if (!status.ok() && service_ != nullptr) {
    service_->SetFatalError(status);
  }
  if (service_ != nullptr && control_task_ != nullptr) {
    service_->CompleteTask(control_task_, status);
  }
  control_task_ = nullptr;
  ResetWorkingState();
  state_ = State::kIdle;
}

void NoFDBL0ReclaimTask::Fail(const Status& status) {
  Finish(status.ok() ? Status::IOError("NoFDB L0 reclaim failed") : status);
}

void NoFDBL0ReclaimTask::ResetWorkingState() {
  reclaimable_.clear();
  edit_.Clear();
  db_ = nullptr;
}

void NoFDBL0ReclaimTask::Reset() {
  if (service_ != nullptr && control_task_ != nullptr) {
    service_->CompleteTask(control_task_,
                           Status::Aborted("NoFDB L0 reclaim reset"));
  }
  control_task_ = nullptr;
  ResetWorkingState();
  status_ = Status::OK();
  state_ = State::kIdle;
}

NoFDBL0CompactionTask::NoFDBL0CompactionTask() {
  pending_outputs_.reserve(8);
  level_ptrs_.fill(0);
}

NoFDBL0CompactionTask::~NoFDBL0CompactionTask() { Reset(); }

void NoFDBL0CompactionTask::Init(uint32_t worker_id,
                                 NoFDBBackgroundService* service) {
  worker_id_ = worker_id;
  service_ = service;
}

bool NoFDBL0CompactionTask::TryStart(NoFDBBackgroundIO* io) {
  (void)io;
  if (active() || service_ == nullptr || !service_->IsMainWorker(worker_id_)) {
    return false;
  }
  if (!ShouldStart()) {
    return false;
  }

  db_ = service_->db();
  if (db_ == nullptr) {
    return false;
  }

  NoFDBBackgroundTask* task = nullptr;
  Status s = service_->AllocateTask(NoFDBBackgroundTaskKind::kL0Compaction,
                                    NoFDBBackgroundTaskPriority::kUrgent,
                                    &task);
  if (!s.ok()) {
    if (!s.IsBusy()) {
      service_->SetFatalError(s);
    }
    db_ = nullptr;
    return false;
  }

  task->assigned_worker = worker_id_;
  task->state = NoFDBBackgroundTaskState::kRunning;
  control_task_ = task;
  status_ = Status::OK();
  state_ = State::kQueued;
  return true;
}

bool NoFDBL0CompactionTask::ShouldStart() const {
  if (service_ == nullptr || !service_->IsMainWorker(worker_id_)) {
    return false;
  }
  NoFDBImpl* db = service_->db();
  if (db == nullptr || db->versions_ == nullptr || db->ss_manager_ == nullptr) {
    return false;
  }
  MutexLock lock(&db->mutex_);
  if (!db->bg_error_.ok() || db->shutdown_) {
    return false;
  }
  if (db->versions_->OnlyNeedDeletes(0)) {
    return false;
  }
  return service_->L0CompactionRequested() ||
         db->versions_->NeedsL0Compaction();
}

bool NoFDBL0CompactionTask::Advance(NoFDBBackgroundIO* io) {
  if (state_ == State::kIdle || state_ == State::kDone ||
      state_ == State::kFailed) {
    return false;
  }
  if (io == nullptr || service_ == nullptr || db_ == nullptr ||
      control_task_ == nullptr) {
    Fail(Status::InvalidArgument("invalid NoFDB L0 compaction task state"), io);
    return true;
  }

  switch (state_) {
    case State::kIdle:
    case State::kDone:
    case State::kFailed:
      return false;

    case State::kQueued:
      state_ = State::kPreparePlan;
      return true;

    case State::kPreparePlan: {
      Status s = PickAndReservePlan();
      if (s.IsBusy()) {
        Finish(Status::OK(), io);
        service_->ClearL0CompactionRequest();
        return true;
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      state_ = State::kPrepareInputs;
      return true;
    }

    case State::kPrepareInputs: {
      Status s = PrepareEditAndInputs();
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      state_ = trivial_move_ ? State::kReadyToCommit : State::kStartStreams;
      return true;
    }

    case State::kStartStreams: {
      Status s = StartStreams(io);
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      state_ = State::kMergeAndWrite;
      return true;
    }

    case State::kMergeAndWrite: {
      bool made_progress = false;
      Status s = AdvanceMergeAndWrite(io, &made_progress);
      if (s.IsBusy()) {
        return made_progress;
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      return made_progress;
    }

    case State::kFinishOutputs: {
      bool done = false;
      Status s = FinishOutputs(io, &done);
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      if (done) {
        state_ = State::kReadyToCommit;
      }
      return true;
    }

    case State::kReadyToCommit: {
      Status s = SubmitMetadataCommit();
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s, io);
      }
      return true;
    }

    case State::kCommitting:
      if (control_task_->state == NoFDBBackgroundTaskState::kDone) {
        state_ = State::kCommitted;
        return true;
      }
      if (control_task_->state == NoFDBBackgroundTaskState::kFailed) {
        Fail(control_task_->status, io);
        return true;
      }
      return false;

    case State::kCommitted: {
      Status s = PublishPendingCacheInstalls();
      if (s.ok()) {
        s = ApplyPendingLevelTransfers();
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      if (request_reclaim_after_commit_) {
        service_->RequestL0Compaction();
      } else {
        service_->ClearL0CompactionRequest();
      }
      Finish(Status::OK(), io);
      return true;
    }
  }
  return false;
}

Status NoFDBL0CompactionTask::PickAndReservePlan() {
  if (db_ == nullptr || db_->versions_ == nullptr || service_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 compaction plan state");
  }

  Status s;
  {
    MutexLock lock(&db_->mutex_);
    if (!db_->bg_error_.ok() || db_->shutdown_) {
      return Status::Busy("NoFDB L0 compaction blocked by DB shutdown/error");
    }
    if (db_->versions_->OnlyNeedDeletes(0)) {
      return Status::Busy("NoFDB L0 only needs reclaim");
    }
    if (!service_->L0CompactionRequested() &&
        !db_->versions_->NeedsL0Compaction()) {
      return Status::Busy("NoFDB L0 compaction not needed");
    }
    s = db_->versions_->PickCompactionPlan(0, &plan_);
  }
  if (!s.ok()) {
    return s;
  }
  if (!plan_.valid()) {
    return Status::Busy("NoFDB L0 compaction plan invalid");
  }

  return service_->compaction_reservations()->TryReserve(
      worker_id_, control_task_->task_id, plan_,
      db_->internal_comparator_.user_comparator(), &reservation_);
}

Status NoFDBL0CompactionTask::PrepareEditAndInputs() {
  if (plan_.trivial_move()) {
    return PrepareTrivialMove();
  }
  Status s = MarkInputsDead(true);
  if (!s.ok()) {
    return s;
  }
  edit_.SetCompactPointer(0, plan_.largest());
  min_sequence_ = db_->versions_->LastSequence();
  level_ptrs_.fill(0);
  current_user_key_.clear();
  has_current_user_key_ = false;
  last_sequence_for_key_ = kMaxSequenceNumber;
  request_reclaim_after_commit_ = true;
  return PrepareStreamingInputs();
}

Status NoFDBL0CompactionTask::PrepareTrivialMove() {
  const std::vector<SSMetaData*>& inputs = plan_.inputs(0);
  if (inputs.size() != 1 || !plan_.inputs(1).empty()) {
    return Status::InvalidArgument("invalid NoFDB L0 trivial move plan");
  }
  edit_.Clear();
  edit_.SetCompactPointer(0, plan_.largest());
  edit_.RemoveSSDefinitionOnlyMeta(0, *inputs[0]);

  SSMetaData moved = SSMetaData::copy_simple(*inputs[0]);
  moved.level = plan_.output_level();
  moved.version_no = db_->versions_->NewSSNumber();
  edit_.AddSSDefinition(plan_.output_level(), moved);

  trivial_move_ = true;
  pending_level_transfer_ = true;
  request_reclaim_after_commit_ = false;
  return Status::OK();
}

Status NoFDBL0CompactionTask::PrepareStreamingInputs() {
  if (db_ == nullptr || db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 stream input state");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  stream_inputs_.clear();
  merge_inputs_.clear();
  const uint64_t lba_size = allocator->GetLbaSize();
  for (uint8_t input_index = 0; input_index < 2; ++input_index) {
    const uint8_t level = plan_.source_level() + input_index;
    for (const SSMetaData* meta : plan_.inputs(input_index)) {
      std::unique_ptr<NoFDBCompactionStreamInput> input(
          new NoFDBCompactionStreamInput());
      Status s = input->Prepare(level, meta, lba_size,
                                NoFDBConfig::background_compaction_stream_window_bytes,
                                NoFDBConfig::background_compaction_stream_spill_bytes);
      if (!s.ok()) {
        return s;
      }
      merge_inputs_.push_back(input.get());
      stream_inputs_.push_back(std::move(input));
    }
  }
  Status s = merge_cursor_.Reset(&db_->versions_->icmp_, merge_inputs_);
  if (!s.ok()) {
    return s;
  }
  return output_writer_.Init(plan_.output_level(),
                             db_->ss_manager_->GetSSTableAllocator(),
                             db_->versions_->icmp_.user_comparator(),
                             NoFDBConfig::max_bytes_sstable_ln);
}

Status NoFDBL0CompactionTask::StartStreams(NoFDBBackgroundIO* io) {
  while (next_input_to_start_ < stream_inputs_.size()) {
    Status s = stream_inputs_[next_input_to_start_]->Start(io);
    if (s.IsBusy()) {
      return s;
    }
    if (!s.ok()) {
      return s;
    }
    ++next_input_to_start_;
  }
  return Status::OK();
}

Status NoFDBL0CompactionTask::AdvanceMergeAndWrite(
    NoFDBBackgroundIO* io, bool* made_progress) {
  if (made_progress == nullptr) {
    return Status::InvalidArgument("NoFDB L0 compaction progress output null");
  }
  *made_progress = false;
  if (output_writer_.has_active_write()) {
    bool completed = false;
    Status s = output_writer_.AdvanceActiveWrite(io, &completed);
    if (s.IsBusy()) {
      return s;
    }
    if (!s.ok()) {
      return s;
    }
    *made_progress = completed;
    if (!completed) {
      return Status::Busy("NoFDB L0 output write in progress");
    }
  }

  Status s = merge_cursor_.Advance(io);
  if (!s.ok()) {
    return s;
  }
  if (merge_cursor_.status() == NoFDBCompactionStreamMergeStatus::kNeedInput) {
    return Status::Busy("NoFDB L0 stream merge needs input");
  }
  if (merge_cursor_.status() == NoFDBCompactionStreamMergeStatus::kExhausted) {
    state_ = State::kFinishOutputs;
    *made_progress = true;
    return Status::OK();
  }
  if (merge_cursor_.status() == NoFDBCompactionStreamMergeStatus::kFailed) {
    return merge_cursor_.error();
  }
  if (!merge_cursor_.Valid()) {
    return Status::Busy("NoFDB L0 stream merge not ready");
  }

  bool drop = false;
  s = ShouldDropCurrentEntry(merge_cursor_.key(), &drop);
  if (!s.ok()) {
    return s;
  }
  if (!drop) {
    bool accepted = false;
    s = output_writer_.Apply(merge_cursor_.key(), merge_cursor_.value(), io,
                             &accepted);
    if (s.IsBusy()) {
      return s;
    }
    if (!s.ok()) {
      return s;
    }
    if (!accepted) {
      return Status::Busy("NoFDB L0 output did not accept entry");
    }
  }
  s = merge_cursor_.ConsumeTop(io);
  if (!s.ok()) {
    return s;
  }
  *made_progress = true;
  return Status::OK();
}

Status NoFDBL0CompactionTask::FinishOutputs(NoFDBBackgroundIO* io,
                                            bool* done) {
  if (done == nullptr) {
    return Status::InvalidArgument("NoFDB L0 finish output done null");
  }
  *done = false;
  if (output_writer_.has_active_write()) {
    bool completed = false;
    Status s = output_writer_.AdvanceActiveWrite(io, &completed);
    if (s.IsBusy()) {
      return s;
    }
    if (!s.ok()) {
      return s;
    }
    if (!completed) {
      return Status::Busy("NoFDB L0 output write in progress");
    }
  }

  bool writer_done = false;
  Status s = output_writer_.Finish(io, &writer_done);
  if (s.IsBusy()) {
    return s;
  }
  if (!s.ok()) {
    return s;
  }
  if (!writer_done) {
    return Status::Busy("NoFDB L0 output writer not done");
  }

  s = output_writer_.TakeCommittedOutputs(&pending_outputs_);
  if (!s.ok()) {
    return s;
  }
  for (NoFDBCompactionOutputRecord& output : pending_outputs_) {
    if (output.meta.version_no == 0) {
      output.meta.version_no = db_->versions_->NewSSNumber();
    }
    edit_.AddSSDefinition(plan_.output_level(), output.meta);
  }
  *done = true;
  return Status::OK();
}

Status NoFDBL0CompactionTask::SubmitMetadataCommit() {
  Status s = db_->CaptureOwnerWALStateForMetadata(&edit_);
  if (!s.ok()) {
    return s;
  }
  NoFDBBackgroundTask* commit_task = nullptr;
  s = service_->AllocateTask(NoFDBBackgroundTaskKind::kMetadataCommit,
                             NoFDBBackgroundTaskPriority::kUrgent,
                             &commit_task);
  if (!s.ok()) {
    return s;
  }
  commit_task->assigned_worker = worker_id_;
  commit_task->commit.versions = db_->versions_;
  commit_task->commit.edit = &edit_;
  commit_task->commit.version_ref_lock = db_->_lock_imm_and_version_ref;
  commit_task->commit.owner_task = control_task_;
  commit_task->commit.source_kind = NoFDBBackgroundTaskKind::kL0Compaction;
  s = service_->SubmitMetadataCommit(worker_id_, commit_task);
  if (!s.ok()) {
    service_->CompleteTask(commit_task, s);
    return s;
  }
  control_task_->state = NoFDBBackgroundTaskState::kWaitingCommit;
  state_ = State::kCommitting;
  return Status::OK();
}

Status NoFDBL0CompactionTask::PublishPendingCacheInstalls() {
  if (db_ == nullptr || db_->versions_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 cache publish state");
  }
  for (NoFDBCompactionOutputRecord& output : pending_outputs_) {
    if (output.index == nullptr) {
      continue;
    }
    Status s = Status::OK();
    if (db_->versions_->_index_cache != nullptr) {
      s = db_->versions_->_index_cache->InsertCache(
          output.meta, plan_.output_level(), *output.index);
      if (!s.ok()) {
        return s;
      }
    }
    if (db_->versions_->_sstable_index_cache != nullptr) {
      s = db_->versions_->_sstable_index_cache->InsertCache(output.meta,
                                                            output.index);
      if (!s.ok()) {
        output.index = nullptr;
        return s;
      }
      output.index = nullptr;
    } else {
      delete output.index;
      output.index = nullptr;
    }
  }
  pending_outputs_.clear();
  return Status::OK();
}

Status NoFDBL0CompactionTask::ApplyPendingLevelTransfers() {
  if (!pending_level_transfer_) {
    return Status::OK();
  }
  if (db_ == nullptr || db_->ss_manager_ == nullptr ||
      db_->ss_manager_->GetSSTableAllocator() == nullptr) {
    return Status::InvalidArgument("invalid NoFDB L0 transfer state");
  }
  pending_level_transfer_ = false;
  return db_->ss_manager_->GetSSTableAllocator()
      ->TransferAllocatedSSTableLevel(0, plan_.output_level());
}

Status NoFDBL0CompactionTask::MarkInputsDead(bool physical_reclaim) {
  edit_.Clear();
  uint64_t l0_lba = 0;
  uint64_t l0_count = 0;
  uint64_t l0_number = 0;
  bool has_l0 = false;

  for (uint8_t input_index = 0; input_index < 2; ++input_index) {
    const uint8_t level = plan_.source_level() + input_index;
    for (SSMetaData* meta : plan_.inputs(input_index)) {
      if (meta == nullptr) {
        continue;
      }
      if (!physical_reclaim && level == 0) {
        edit_.RemoveSSDefinitionOnlyMeta(level, *meta);
      } else {
        edit_.RemoveSSDefinition(level, *meta);
      }
      if (level == 0 && physical_reclaim) {
        if (!has_l0 || meta->version_no < l0_number) {
          l0_number = meta->version_no;
          l0_lba = meta->LBAInfo.lba_start_;
          has_l0 = true;
        }
        l0_count += meta->LBAInfo.lba_offset_;
      }
    }
  }

  if (has_l0) {
    std::pair<uint64_t, uint64_t> deleted_range;
    if (plan_.version() != nullptr &&
        plan_.version()->ss_deleted_range_.first != 0) {
      deleted_range =
          std::make_pair(plan_.version()->ss_deleted_range_.first,
                         l0_count + plan_.version()->ss_deleted_range_.second);
    } else {
      deleted_range = std::make_pair(l0_lba, l0_count);
    }
    edit_.AddDeletedRange(deleted_range);
  }
  return Status::OK();
}

Status NoFDBL0CompactionTask::ShouldDropCurrentEntry(const Slice& key,
                                                     bool* drop) {
  if (drop == nullptr) {
    return Status::InvalidArgument("NoFDB L0 drop output is null");
  }
  *drop = false;
  ParsedInternalKey ikey;
  Status s = ParseInternalKey(key, &ikey, false);
  if (!s.ok()) {
    current_user_key_.clear();
    has_current_user_key_ = false;
    last_sequence_for_key_ = kMaxSequenceNumber;
    return Status::Corruption("invalid internal key during NoFDB L0 compaction");
  }

  const Comparator* ucmp = db_->versions_->icmp_.user_comparator();
  if (!has_current_user_key_ ||
      ucmp->Compare(ikey.user_key, Slice(current_user_key_)) != 0) {
    current_user_key_.assign(ikey.user_key.data(), ikey.user_key.size());
    has_current_user_key_ = true;
    last_sequence_for_key_ = kMaxSequenceNumber;
  }

  if (last_sequence_for_key_ <= min_sequence_) {
    *drop = true;
  } else if (ikey.type == kTypeDeletion && ikey.sequence <= min_sequence_ &&
             IsBaseLevelForKey(ikey.user_key)) {
    *drop = true;
  }
  last_sequence_for_key_ = ikey.sequence;
  return Status::OK();
}

bool NoFDBL0CompactionTask::IsBaseLevelForKey(const Slice& user_key) {
  if (plan_.version() == nullptr || db_ == nullptr || db_->versions_ == nullptr) {
    return true;
  }
  const Comparator* user_cmp = db_->versions_->icmp_.user_comparator();
  for (uint8_t level = plan_.output_level(); level < NoFDBConfig::level_count;
       ++level) {
    const std::vector<SSMetaData*>& sstables = plan_.version()->ss_[level];
    while (level_ptrs_[level] < sstables.size()) {
      SSMetaData* meta = sstables[level_ptrs_[level]];
      if (user_cmp->Compare(user_key, meta->largest.user_key()) <= 0) {
        if (user_cmp->Compare(user_key, meta->smallest.user_key()) >= 0) {
          return false;
        }
        break;
      }
      ++level_ptrs_[level];
    }
  }
  return true;
}

void NoFDBL0CompactionTask::Finish(const Status& status,
                                   NoFDBBackgroundIO* io) {
  status_ = status;
  if (!status.ok() && service_ != nullptr) {
    service_->SetFatalError(status);
  }
  ReleaseReservation();
  if (service_ != nullptr && control_task_ != nullptr) {
    service_->CompleteTask(control_task_, status);
  }
  control_task_ = nullptr;
  ResetWorkingState(io);
  state_ = State::kIdle;
}

void NoFDBL0CompactionTask::Fail(const Status& status, NoFDBBackgroundIO* io) {
  Finish(status.ok() ? Status::IOError("NoFDB L0 compaction failed") : status,
         io);
}

void NoFDBL0CompactionTask::ReleaseReservation() {
  if (service_ != nullptr && reservation_.active) {
    service_->compaction_reservations()->Release(&reservation_);
  }
}

void NoFDBL0CompactionTask::ReleaseStreamInputs(NoFDBBackgroundIO* io) {
  if (io != nullptr) {
    for (auto& input : stream_inputs_) {
      if (input != nullptr) {
        input->Reset(io).PermitUncheckedError();
      }
    }
  }
  stream_inputs_.clear();
  merge_inputs_.clear();
  merge_cursor_.Clear();
}

void NoFDBL0CompactionTask::DeletePendingIndexes() {
  for (NoFDBCompactionOutputRecord& output : pending_outputs_) {
    delete output.index;
    output.index = nullptr;
  }
  pending_outputs_.clear();
}

void NoFDBL0CompactionTask::ResetWorkingState(NoFDBBackgroundIO* io) {
  ReleaseStreamInputs(io);
  if (io != nullptr) {
    output_writer_.Reset(io).PermitUncheckedError();
  }
  DeletePendingIndexes();
  plan_.Reset();
  edit_.Clear();
  next_input_to_start_ = 0;
  trivial_move_ = false;
  pending_level_transfer_ = false;
  request_reclaim_after_commit_ = false;
  min_sequence_ = 0;
  current_user_key_.clear();
  has_current_user_key_ = false;
  last_sequence_for_key_ = kMaxSequenceNumber;
  level_ptrs_.fill(0);
  db_ = nullptr;
}

void NoFDBL0CompactionTask::Reset(NoFDBBackgroundIO* io) {
  if (service_ != nullptr && control_task_ != nullptr) {
    service_->CompleteTask(control_task_,
                           Status::Aborted("NoFDB L0 compaction reset"));
  }
  control_task_ = nullptr;
  ReleaseReservation();
  ResetWorkingState(io);
  status_ = Status::OK();
  state_ = State::kIdle;
}

}  // namespace ROCKSDB_NAMESPACE
