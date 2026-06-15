#include "db/nofdb/background/nofdb_flush_task.h"

#include <algorithm>
#include <cassert>
#include <limits>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_index_cache.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/table/nofdb_sstable_index_cache.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint32_t ClampSSTableWriteBytes(uint64_t bytes) {
  return bytes > std::numeric_limits<uint32_t>::max()
             ? std::numeric_limits<uint32_t>::max()
             : static_cast<uint32_t>(bytes);
}

}  // namespace

NoFDBFlushEpochTask::NoFDBFlushEpochTask() {
  committed_metas_.reserve(8);
  pending_cache_installs_.reserve(8);
}

NoFDBFlushEpochTask::~NoFDBFlushEpochTask() { Reset(); }

void NoFDBFlushEpochTask::Init(uint32_t worker_id,
                               NoFDBBackgroundService* service) {
  worker_id_ = worker_id;
  service_ = service;
  reclaim_task_.Init(worker_id, service);
}

bool NoFDBFlushEpochTask::owns_owner(uint32_t owner_id) const {
  return active() && owner_ != nullptr && owner_->owner_id == owner_id;
}

uint32_t NoFDBFlushEpochTask::owner_id() const {
  return owner_ == nullptr ? std::numeric_limits<uint32_t>::max()
                           : owner_->owner_id;
}

bool NoFDBFlushEpochTask::needs_l0_space_compaction() const {
  return active() &&
         (state_ == State::kWaitingL0Space || compaction_requested_for_space_);
}

bool NoFDBFlushEpochTask::TryStart(uint32_t owner_id, NoFDBBackgroundIO* io) {
  (void)io;
  if (active() || service_ == nullptr) {
    return false;
  }
  db_ = service_->db();
  if (db_ == nullptr || owner_id >= db_->foreground_owner_count_) {
    db_ = nullptr;
    return false;
  }
  NoFDBForegroundOwnerState* owner = db_->foreground_owners_[owner_id].get();
  if (owner == nullptr || owner->sealed_epochs.empty()) {
    db_ = nullptr;
    return false;
  }

  Status s = StartForOwner(owner);
  if (!s.ok()) {
    if (!s.IsBusy() && service_ != nullptr) {
      service_->SetFatalError(s);
    }
    Reset();
    return false;
  }
  return true;
}

Status NoFDBFlushEpochTask::StartForOwner(
    NoFDBForegroundOwnerState* owner) {
  assert(owner != nullptr);
  NoFDBBackgroundTask* task = nullptr;
  Status s = service_->AllocateTask(NoFDBBackgroundTaskKind::kFlushEpoch,
                                    NoFDBBackgroundTaskPriority::kNormal,
                                    &task);
  if (!s.ok()) {
    return s;
  }

  NoFDBSealedMemtableEpoch* sealed = owner->sealed_epochs.ConsumerFront();
  if (sealed == nullptr || sealed->memtable == nullptr) {
    service_->CompleteTask(task, Status::OK());
    return Status::Busy("NoFDB owner has no sealed MemTable epoch");
  }

  task->assigned_worker = worker_id_;
  task->owner_id = owner->owner_id;
  task->epoch_id = sealed->mem_epoch_id;
  task->state = NoFDBBackgroundTaskState::kRunning;

  owner_ = owner;
  sealed_ = sealed;
  control_task_ = task;
  status_ = Status::OK();
  state_ = State::kQueued;
  committed_metas_.clear();
  for (NoFDBPendingCacheInstall& pending : pending_cache_installs_) {
    delete pending.index;
    pending.index = nullptr;
  }
  pending_cache_installs_.clear();
  edit_.Clear();
  l0_version_no_ = 0;
  l0_version_assigned_ = false;
  iterator_exhausted_ = false;
  compaction_requested_for_space_ = false;
  return Status::OK();
}

bool NoFDBFlushEpochTask::Advance(NoFDBBackgroundIO* io) {
  if (!active()) {
    return false;
  }
  return AdvanceActive(io);
}

bool NoFDBFlushEpochTask::AdvanceActive(NoFDBBackgroundIO* io) {
  const bool needs_sealed_epoch =
      state_ != State::kEnqueueWALReclaim &&
      state_ != State::kWaitingWALReclaim &&
      state_ != State::kDone &&
      state_ != State::kFailed;
  if (io == nullptr || service_ == nullptr || db_ == nullptr ||
      control_task_ == nullptr || owner_ == nullptr ||
      (needs_sealed_epoch && sealed_ == nullptr)) {
    Fail(Status::InvalidArgument("invalid NoFDB flush task state"));
    return true;
  }

  switch (state_) {
    case State::kIdle:
    case State::kDone:
    case State::kFailed:
      return false;

    case State::kQueued:
      state_ = State::kWaitingForegroundDrain;
      return true;

    case State::kWaitingForegroundDrain:
      if (sealed_->epoch_state != nullptr &&
          sealed_->epoch_state->in_flight() != 0) {
        return false;
      }
      state_ = State::kWaitingL0Space;
      return true;

    case State::kWaitingL0Space:
      if (!HasL0Space()) {
        RequestL0Compaction();
        return false;
      }
      state_ = State::kBuildingSSTable;
      return true;

    case State::kBuildingSSTable: {
      Status s = BuildAndMaybeSubmit(io);
      if (!s.ok()) {
        if (s.IsBusy()) {
          return false;
        }
        ReleaseActiveIO(io);
        Fail(s);
      }
      return true;
    }

    case State::kSubmittingSSTableIO:
      state_ = State::kWaitingSSTableIO;
      return true;

    case State::kWaitingSSTableIO: {
      Status s = CompleteActiveSSTableIO(io);
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        ReleaseActiveIO(io);
        Fail(s);
      }
      return true;
    }

    case State::kReadyToCommit: {
      Status s = SubmitMetadataCommit();
      if (!s.ok()) {
        if (s.IsBusy()) {
          return false;
        }
        Fail(s);
      }
      return true;
    }

    case State::kCommitting:
      if (control_task_->state == NoFDBBackgroundTaskState::kDone) {
        state_ = State::kCommitted;
        return true;
      }
      if (control_task_->state == NoFDBBackgroundTaskState::kFailed) {
        Fail(control_task_->status);
        return true;
      }
      return false;

    case State::kCommitted: {
      Status s = FinishCommittedEpoch();
      if (!s.ok()) {
        Fail(s);
      }
      return true;
    }

    case State::kEnqueueWALReclaim: {
      Status s = reclaim_task_.Start(db_, owner_, control_task_->epoch_id);
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s);
        return true;
      }
      state_ = State::kWaitingWALReclaim;
      return true;
    }

    case State::kWaitingWALReclaim:
      if (reclaim_task_.Advance(io) || reclaim_task_.done()) {
        if (!reclaim_task_.status().ok()) {
          Fail(reclaim_task_.status());
          return true;
        }
        if (!reclaim_task_.done()) {
          return true;
        }
        reclaim_task_.Reset();
        status_ = Status::OK();
        state_ = State::kDone;
        CompleteControlTask(Status::OK());
        ResetWorkingState();
        state_ = State::kIdle;
        return true;
      }
      return false;
  }

  return false;
}

Status NoFDBFlushEpochTask::EnsureIterator() {
  if (iterator_ != nullptr) {
    return Status::OK();
  }
  if (sealed_ == nullptr || sealed_->memtable == nullptr) {
    return Status::InvalidArgument("NoFDB flush MemTable is null");
  }
  iterator_ = sealed_->memtable->NewIterator();
  if (iterator_ == nullptr) {
    return Status::IOError("NoFDB flush MemTable iterator allocation failed");
  }
  iterator_->SeekToFirst();
  return Status::OK();
}

Status NoFDBFlushEpochTask::StartNewSSTable(NoFDBBackgroundIO* io) {
  if (io == nullptr || db_ == nullptr || db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable builder input");
  }
  if (active_io_ != nullptr) {
    return Status::InvalidArgument("NoFDB flush SSTable I/O already active");
  }

  const uint64_t max_bytes = NoFDBConfig::level_sstable_max_size_in_bytes[0];
  Status s = io->AllocateOutputSSTIO(max_bytes, &active_io_);
  if (!s.ok()) {
    return s;
  }

  active_meta_ = SSMetaData();
  active_meta_.level = 0;
  active_meta_.L0.parallel_no = sealed_->storage_stripe;
  active_desc_ = NoFDBSSTableWriteDescriptor();
  active_lba_range_ = {0, 0};
  active_lba_allocated_ = false;

  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    io->ReleaseIO(active_io_);
    active_io_ = nullptr;
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }
  s = builder_.Reset(&active_meta_, static_cast<char*>(active_io_->buffer()),
                     active_io_->buffer_capacity(), allocator->GetLbaSize(),
                     NoFIOEngineSource::Flush);
  if (!s.ok()) {
    io->ReleaseIO(active_io_);
    active_io_ = nullptr;
  }
  return s;
}

Status NoFDBFlushEpochTask::BuildAndMaybeSubmit(NoFDBBackgroundIO* io) {
  Status s = EnsureIterator();
  if (!s.ok()) {
    return s;
  }
  if (iterator_exhausted_) {
    state_ = State::kReadyToCommit;
    return Status::OK();
  }
  if (active_io_ == nullptr) {
    s = StartNewSSTable(io);
    if (!s.ok()) {
      return s;
    }
  }

  const uint64_t max_bytes = NoFDBConfig::level_sstable_max_size_in_bytes[0];
  while (iterator_->Valid()) {
    const Slice key = iterator_->key();
    const Slice value = iterator_->value();
    if (builder_.kv_count() > 0 &&
        builder_.WouldExceed(key, value, max_bytes)) {
      return FinalizeAndSubmitActiveSSTable(io);
    }
    s = builder_.Apply(key, value);
    if (!s.ok()) {
      return s;
    }
    iterator_->Next();
  }

  iterator_exhausted_ = true;
  if (builder_.kv_count() > 0) {
    return FinalizeAndSubmitActiveSSTable(io);
  }
  state_ = State::kReadyToCommit;
  return Status::OK();
}

Status NoFDBFlushEpochTask::FinalizeAndSubmitActiveSSTable(
    NoFDBBackgroundIO* io) {
  if (io == nullptr || active_io_ == nullptr || db_ == nullptr ||
      db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable submit state");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  Status s = builder_.Finalize(&active_desc_);
  if (!s.ok()) {
    return s;
  }
  s = active_desc_.Validate(allocator->GetLbaSize());
  if (!s.ok()) {
    return s;
  }
  s = allocator->AllocateSSTableAddr(0, active_lba_range_);
  if (!s.ok()) {
    return s;
  }
  active_lba_allocated_ = true;
  active_desc_.lba_start = active_lba_range_.first;
  active_desc_.lba_end = active_lba_range_.second;
  SSMetaData::SetLBAInfo(active_desc_.meta, active_desc_.lba_start,
                         active_desc_.lba_end);
  SSMetaData::SetLBAOffset(active_desc_.meta,
                           active_desc_.lba_offset_blocks);

  const uint64_t offset = active_desc_.lba_start * allocator->GetLbaSize();
  s = io->SubmitWrite(active_io_, offset,
                      ClampSSTableWriteBytes(active_desc_.bytes),
                      NoFIOEngineSource::Flush);
  if (!s.ok()) {
    ReturnActiveLBA();
    return s;
  }
  active_desc_.io_handle = active_io_;
  state_ = State::kSubmittingSSTableIO;
  return Status::OK();
}

Status NoFDBFlushEpochTask::CompleteActiveSSTableIO(NoFDBBackgroundIO* io) {
  if (io == nullptr || active_io_ == nullptr || db_ == nullptr ||
      db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable completion");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(active_io_, &completion);
  if (!s.ok()) {
    return s;
  }
  if (completion == NoFIOCompletionStatus::InProgress) {
    return Status::Busy("NoFDB flush SSTable I/O in progress");
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(active_io_, &result);
  if (!s.ok()) {
    ReturnActiveLBA();
    ReleaseActiveIO(io);
    return s;
  }
  if (result != NoFOpAck::Succeeded) {
    ReturnActiveLBA();
    ReleaseActiveIO(io);
    return Status::IOError("NoFDB flush SSTable I/O failed");
  }

  if (active_meta_.version_no == 0) {
    active_meta_.version_no = db_->versions_->NewSSNumber();
  }
  s = BuildPendingIndexCacheInstall();
  if (!s.ok()) {
    ReturnActiveLBA();
    ReleaseActiveIO(io);
    return s;
  }
  committed_metas_.push_back(active_meta_);
  active_lba_allocated_ = false;
  ReleaseActiveIO(io);
  builder_.Abandon();
  state_ = iterator_exhausted_ ? State::kReadyToCommit
                              : State::kWaitingL0Space;
  return Status::OK();
}

Status NoFDBFlushEpochTask::BuildPendingIndexCacheInstall() {
  if (db_ == nullptr || db_->versions_ == nullptr ||
      db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush index cache state");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  NoFDBSSTableView view;
  Status s = NoFDBSSTableFormat::Decode(
      active_desc_.data, active_desc_.bytes, &view,
      NoFDBSSTableBufferOwner::kNone);
  if (!s.ok()) {
    return s;
  }

  SSTableIndexCompressed* iterator = new SSTableIndexCompressed(
      db_->versions_->icmp_.user_comparator(), view,
      active_desc_.lba_start * allocator->GetLbaSize(), allocator->GetLbaSize());
  if (!iterator->ok()) {
    delete iterator;
    return Status::Corruption("NoFDB flush index build failed");
  }

  pending_cache_installs_.push_back({active_meta_, iterator});
  return Status::OK();
}

Status NoFDBFlushEpochTask::SubmitMetadataCommit() {
  if (service_ == nullptr || db_ == nullptr || db_->versions_ == nullptr ||
      control_task_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush metadata commit state");
  }
  edit_.Clear();
  if (!l0_version_assigned_) {
    l0_version_no_ = db_->versions_->NewSSNumberL0();
    l0_version_assigned_ = true;
  }
  for (auto& meta : committed_metas_) {
    if (meta.LBAInfo.lba_offset_ == 0) {
      continue;
    }
    if (meta.version_no == 0) {
      meta.version_no = db_->versions_->NewSSNumber();
    }
    meta.L0.version_no = l0_version_no_;
    edit_.AddSSDefinition(0, meta);
  }
  Status s = db_->CaptureOwnerWALStateForMetadata(&edit_);
  if (!s.ok()) {
    return s;
  }

  NoFDBBackgroundTask* commit_task = nullptr;
  s = service_->AllocateTask(NoFDBBackgroundTaskKind::kMetadataCommit,
                             NoFDBBackgroundTaskPriority::kNormal,
                             &commit_task);
  if (!s.ok()) {
    return s;
  }
  commit_task->assigned_worker = worker_id_;
  commit_task->owner_id = owner_->owner_id;
  commit_task->epoch_id = sealed_->mem_epoch_id;
  commit_task->commit.versions = db_->versions_;
  commit_task->commit.edit = &edit_;
  commit_task->commit.version_ref_lock = db_->_lock_imm_and_version_ref;
  commit_task->commit.owner_task = control_task_;
  commit_task->commit.source_kind = NoFDBBackgroundTaskKind::kFlushEpoch;
  s = service_->SubmitMetadataCommit(worker_id_, commit_task);
  if (!s.ok()) {
    service_->CompleteTask(commit_task, s);
    return s;
  }
  control_task_->state = NoFDBBackgroundTaskState::kWaitingCommit;
  state_ = State::kCommitting;
  return Status::OK();
}

Status NoFDBFlushEpochTask::FinishCommittedEpoch() {
  if (owner_ == nullptr || sealed_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB committed flush state");
  }
  Status s = PublishPendingCacheInstalls();
  if (!s.ok()) {
    return s;
  }
  ReleaseIterator();
  owner_->sealed_epochs.ConsumerPopFrontAfterCommit();
  sealed_ = nullptr;
  state_ = State::kEnqueueWALReclaim;
  return Status::OK();
}

Status NoFDBFlushEpochTask::PublishPendingCacheInstalls() {
  if (db_ == nullptr || db_->versions_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB cache publish state");
  }
  for (NoFDBPendingCacheInstall& pending : pending_cache_installs_) {
    if (pending.index == nullptr) {
      continue;
    }
    Status s = Status::OK();
    if (db_->versions_->_index_cache != nullptr) {
      s = db_->versions_->_index_cache->InsertCache(
          pending.meta, 0, *pending.index);
      if (!s.ok()) {
        return s;
      }
    }
    if (db_->versions_->_sstable_index_cache != nullptr) {
      s = db_->versions_->_sstable_index_cache->InsertCache(
          pending.meta, pending.index);
      if (!s.ok()) {
        pending.index = nullptr;
        return s;
      }
      pending.index = nullptr;
    } else {
      delete pending.index;
      pending.index = nullptr;
    }
  }
  pending_cache_installs_.clear();
  return Status::OK();
}

bool NoFDBFlushEpochTask::HasL0Space() const {
  return db_ != nullptr && db_->ss_manager_ != nullptr &&
         db_->ss_manager_->GetSSTableAllocator() != nullptr &&
         db_->ss_manager_->GetSSTableAllocator()->GetSpaceAvailableInFiles(0) >
             0;
}

void NoFDBFlushEpochTask::RequestL0Compaction() {
  if (service_ == nullptr) {
    return;
  }
  service_->RequestL0Compaction();
  compaction_requested_for_space_ = true;
}

void NoFDBFlushEpochTask::ReleaseActiveIO(NoFDBBackgroundIO* io) {
  if (io != nullptr && active_io_ != nullptr) {
    Status release_status = io->ReleaseIO(active_io_);
    if (!release_status.ok() && service_ != nullptr) {
      service_->SetFatalError(release_status);
    }
  }
  active_io_ = nullptr;
  active_desc_ = NoFDBSSTableWriteDescriptor();
}

void NoFDBFlushEpochTask::ReturnActiveLBA() {
  if (!active_lba_allocated_ || db_ == nullptr || db_->ss_manager_ == nullptr ||
      db_->ss_manager_->GetSSTableAllocator() == nullptr) {
    return;
  }
  Status s = db_->ss_manager_->GetSSTableAllocator()->CollectSSTableAddr(
      0, active_lba_range_);
  if (!s.ok() && service_ != nullptr) {
    service_->SetFatalError(s);
  }
  active_lba_allocated_ = false;
  active_lba_range_ = {0, 0};
}

void NoFDBFlushEpochTask::CompleteControlTask(const Status& status) {
  if (service_ != nullptr && control_task_ != nullptr) {
    service_->CompleteTask(control_task_, status);
  }
  control_task_ = nullptr;
}

void NoFDBFlushEpochTask::Fail(const Status& status) {
  status_ = status.ok() ? Status::IOError("NoFDB flush task failed") : status;
  if (service_ != nullptr) {
    service_->SetFatalError(status_);
  }
  if (control_task_ != nullptr &&
      control_task_->state != NoFDBBackgroundTaskState::kWaitingCommit) {
    CompleteControlTask(status_);
  }
  state_ = State::kFailed;
  ResetWorkingState();
  state_ = State::kIdle;
}

void NoFDBFlushEpochTask::ReleaseIterator() {
  if (iterator_ != nullptr) {
    iterator_->~InternalIterator();
    iterator_ = nullptr;
  }
}

void NoFDBFlushEpochTask::ResetWorkingState() {
  ReleaseIterator();
  if (active_lba_allocated_) {
    ReturnActiveLBA();
  }
  active_io_ = nullptr;
  active_meta_ = SSMetaData();
  active_desc_ = NoFDBSSTableWriteDescriptor();
  active_lba_range_ = {0, 0};
  active_lba_allocated_ = false;
  builder_.Abandon();
  committed_metas_.clear();
  for (NoFDBPendingCacheInstall& pending : pending_cache_installs_) {
    delete pending.index;
    pending.index = nullptr;
  }
  pending_cache_installs_.clear();
  edit_.Clear();
  l0_version_no_ = 0;
  l0_version_assigned_ = false;
  iterator_exhausted_ = false;
  compaction_requested_for_space_ = false;
  owner_ = nullptr;
  sealed_ = nullptr;
  db_ = nullptr;
  reclaim_task_.Reset();
}

void NoFDBFlushEpochTask::Reset() {
  if (control_task_ != nullptr && service_ != nullptr) {
    service_->CompleteTask(control_task_, Status::Aborted("NoFDB flush reset"));
  }
  control_task_ = nullptr;
  ResetWorkingState();
  status_ = Status::OK();
  state_ = State::kIdle;
}

}  // namespace ROCKSDB_NAMESPACE
