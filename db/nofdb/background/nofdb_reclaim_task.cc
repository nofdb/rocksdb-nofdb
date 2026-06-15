#include "db/nofdb/background/nofdb_reclaim_task.h"

#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"

namespace ROCKSDB_NAMESPACE {

void NoFDBWALReclaimTask::Init(uint32_t worker_id,
                               NoFDBBackgroundService* service) {
  worker_id_ = worker_id;
  service_ = service;
}

Status NoFDBWALReclaimTask::Start(NoFDBImpl* db,
                                  NoFDBForegroundOwnerState* owner,
                                  uint64_t mem_epoch_id) {
  if (active()) {
    return Status::Busy("NoFDB WAL reclaim task already active");
  }
  if (service_ == nullptr || db == nullptr || owner == nullptr ||
      owner->wal_manager == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL reclaim task input");
  }

  NoFDBBackgroundTask* task = nullptr;
  Status s = service_->AllocateTask(NoFDBBackgroundTaskKind::kWALReclaim,
                                    NoFDBBackgroundTaskPriority::kNormal,
                                    &task);
  if (!s.ok()) {
    return s;
  }
  task->assigned_worker = worker_id_;
  task->owner_id = owner->owner_id;
  task->epoch_id = mem_epoch_id;
  task->state = NoFDBBackgroundTaskState::kQueued;

  db_ = db;
  owner_ = owner;
  task_ = task;
  mem_epoch_id_ = mem_epoch_id;
  active_wal_ = nullptr;
  status_ = Status::OK();
  state_ = State::kQueued;
  return Status::OK();
}

bool NoFDBWALReclaimTask::Advance(NoFDBBackgroundIO* io) {
  (void)io;
  if (state_ == State::kIdle || state_ == State::kDone ||
      state_ == State::kFailed) {
    return false;
  }
  if (task_ == nullptr || owner_ == nullptr ||
      owner_->wal_manager == nullptr) {
    Fail(Status::InvalidArgument("invalid NoFDB WAL reclaim task state"), io);
    return true;
  }

  task_->state = NoFDBBackgroundTaskState::kRunning;

  switch (state_) {
    case State::kIdle:
    case State::kDone:
    case State::kFailed:
      return false;

    case State::kQueued:
    case State::kCandidateSelected: {
      Status s = owner_->wal_manager->TryStartWALReclaim(&active_wal_);
      if (s.IsBusy()) {
        return false;
      }
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      if (active_wal_ == nullptr) {
        Finish(Status::OK());
        return true;
      }
      state_ = State::kCompleteReclaim;
      return true;
    }

    case State::kCompleteReclaim: {
      Status s = active_wal_->BeginLocalReuse();
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      s = owner_->wal_manager->CompleteWALReclaim(active_wal_);
      if (!s.ok()) {
        Fail(s, io);
        return true;
      }
      active_wal_ = nullptr;
      state_ = State::kCandidateSelected;
      return true;
    }
  }

  return false;
}

void NoFDBWALReclaimTask::Finish(const Status& status) {
  status_ = status;
  state_ = status.ok() ? State::kDone : State::kFailed;
  if (service_ != nullptr && !status.ok()) {
    service_->SetFatalError(status);
  }
  if (service_ != nullptr && task_ != nullptr) {
    service_->CompleteTask(task_, status);
  }
  task_ = nullptr;
}

void NoFDBWALReclaimTask::Fail(const Status& status, NoFDBBackgroundIO* io) {
  (void)io;
  Status final_status =
      status.ok() ? Status::IOError("NoFDB WAL reclaim failed") : status;
  AbortActiveReclaim();
  Finish(final_status);
}

void NoFDBWALReclaimTask::AbortActiveReclaim() {
  if (owner_ != nullptr && owner_->wal_manager != nullptr &&
      active_wal_ != nullptr) {
    owner_->wal_manager->AbortWALReclaim(active_wal_);
  }
  active_wal_ = nullptr;
}

void NoFDBWALReclaimTask::Reset() {
  AbortActiveReclaim();
  db_ = nullptr;
  owner_ = nullptr;
  task_ = nullptr;
  active_wal_ = nullptr;
  mem_epoch_id_ = 0;
  state_ = State::kIdle;
  status_ = Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
