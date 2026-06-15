#include "db/nofdb/background/nofdb_background_commit.h"

#include <chrono>
#include <utility>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/background/nofdb_background_stats.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/index/nofdb_version_set.h"

namespace ROCKSDB_NAMESPACE {

NoFDBBackgroundCommitLane::~NoFDBBackgroundCommitLane() {
  DrainAndStop();
  delete active_context_;
  active_context_ = nullptr;
}

Status NoFDBBackgroundCommitLane::Init(uint32_t worker_count,
                                       uint32_t inbox_capacity,
                                       NoFDBBackgroundTaskPool* task_pool,
                                       NoFDBBackgroundStats* stats) {
  if (worker_count == 0) {
    return Status::InvalidArgument(
        "NoFDB commit lane worker count is zero");
  }
  if (task_pool == nullptr) {
    return Status::InvalidArgument("NoFDB commit lane task pool is null");
  }

  std::vector<std::unique_ptr<NoFDBBackgroundCommitInbox>> inboxes;
  inboxes.reserve(worker_count);
  for (uint32_t i = 0; i < worker_count; ++i) {
    std::unique_ptr<NoFDBBackgroundCommitInbox> inbox(
        new NoFDBBackgroundCommitInbox());
    Status s = inbox->Init(inbox_capacity);
    if (!s.ok()) {
      return s;
    }
    inboxes.push_back(std::move(inbox));
  }

  std::lock_guard<std::mutex> lock(mutex_);
  inboxes_ = std::move(inboxes);
  task_pool_ = task_pool;
  stats_ = stats;
  scan_cursor_.store(0, std::memory_order_relaxed);
  active_task_ = nullptr;
  if (active_context_ == nullptr) {
    active_context_ = new NoFDBVersionSetAsyncCommitContext();
  }
  active_context_->Reset();
  fatal_error_ = Status::OK();
  initialized_ = true;
  return Status::OK();
}

Status NoFDBBackgroundCommitLane::Enqueue(uint32_t producer_worker_id,
                                          NoFDBBackgroundTask* task) {
  if (task == nullptr) {
    return Status::InvalidArgument("NoFDB commit task is null");
  }
  if (task->kind != NoFDBBackgroundTaskKind::kMetadataCommit ||
      !task->commit.Valid()) {
    return Status::InvalidArgument("invalid NoFDB metadata commit task");
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!initialized_) {
      return Status::InvalidArgument("NoFDB commit lane is not initialized");
    }
    if (!fatal_error_.ok()) {
      return fatal_error_;
    }
  }
  if (producer_worker_id >= inboxes_.size()) {
    return Status::InvalidArgument(
        "NoFDB commit task producer worker id is invalid");
  }

  uint32_t depth = 0;
  if (!inboxes_[producer_worker_id]->TryPush(task, &depth)) {
    if (stats_ != nullptr) {
      stats_->RecordTaskQueueFull(NoFDBBackgroundTaskKind::kMetadataCommit);
    }
    return Status::Busy("NoFDB metadata commit inbox is full");
  }
  task->state = NoFDBBackgroundTaskState::kQueued;
  if (stats_ != nullptr) {
    stats_->RecordTaskEnqueued(NoFDBBackgroundTaskKind::kMetadataCommit, depth);
    stats_->RecordCommitEnqueued(task->commit.source_kind, depth);
  }
  return Status::OK();
}

bool NoFDBBackgroundCommitLane::RunCommitBudget(uint32_t owner_worker_id,
                                                uint32_t budget,
                                                NoFDBBackgroundIO* io,
                                                uint32_t* completed) {
  if (completed != nullptr) {
    *completed = 0;
  }
  if (budget == 0 || inboxes_.empty() || io == nullptr) {
    return false;
  }

  uint32_t local_completed = 0;
  bool progress = false;

  if (active_task_ != nullptr) {
    bool done = false;
    Status s = AdvanceActiveCommit(io, &done);
    progress = true;
    if (!s.ok() || done) {
      FinishActiveCommit(s);
      ++local_completed;
    }
  }

  while (active_task_ == nullptr && local_completed < budget) {
    NoFDBBackgroundTask* task = nullptr;
    uint32_t depth = 0;
    if (!PopNextTask(&task, &depth)) {
      break;
    }
    if (stats_ != nullptr) {
      stats_->RecordTaskDequeued(NoFDBBackgroundTaskKind::kMetadataCommit,
                                 depth);
    }
    task->assigned_worker = owner_worker_id;
    task->state = NoFDBBackgroundTaskState::kRunning;
    Status s = StartActiveCommit(owner_worker_id, task, io);
    progress = true;
    if (!s.ok()) {
      FinishActiveCommit(s);
      ++local_completed;
    }
  }
  if (completed != nullptr) {
    *completed = local_completed;
  }
  return progress || local_completed > 0;
}

bool NoFDBBackgroundCommitLane::HasPendingWork() const {
  if (active_task_ != nullptr) {
    return true;
  }
  for (const auto& inbox : inboxes_) {
    if (inbox != nullptr && inbox->size() > 0) {
      return true;
    }
  }
  return false;
}

void NoFDBBackgroundCommitLane::DrainAndStop() {
  // There is no dedicated commit thread in Step 4B. Commit work is advanced by
  // worker 0 through RunCommitBudget(). Step 4C defines in-flight async commit
  // drain semantics before real flush metadata commits use this path.
}

Status NoFDBBackgroundCommitLane::fatal_error() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return fatal_error_;
}

Status NoFDBBackgroundCommitLane::StartActiveCommit(
    uint32_t owner_worker_id, NoFDBBackgroundTask* task,
    NoFDBBackgroundIO* io) {
  if (active_task_ != nullptr) {
    return Status::Busy("NoFDB metadata commit already active");
  }
  if (task == nullptr || !task->commit.Valid() || io == nullptr) {
    return Status::InvalidArgument("invalid NoFDB metadata commit task");
  }

  active_task_ = task;
  active_context_->Reset();
  active_start_time_ = std::chrono::steady_clock::now();
  task->assigned_worker = owner_worker_id;
  Status s = task->commit.versions->StartAsyncMetadataCommit(
      task->commit.edit, task->commit.version_ref_lock, io,
      active_context_);
  if (!s.ok()) {
    return s;
  }
  return Status::OK();
}

Status NoFDBBackgroundCommitLane::AdvanceActiveCommit(NoFDBBackgroundIO* io,
                                                      bool* done) {
  if (done == nullptr || io == nullptr) {
    return Status::InvalidArgument("NoFDB active metadata commit poll null");
  }
  *done = false;
  if (active_task_ == nullptr) {
    return Status::InvalidArgument("NoFDB metadata commit is not active");
  }
  return active_task_->commit.versions->PollAsyncMetadataCommit(
      io, active_context_, done);
}

void NoFDBBackgroundCommitLane::FinishActiveCommit(const Status& status) {
  NoFDBBackgroundTask* task = active_task_;
  const uint64_t latency_ns =
      task == nullptr
          ? 0
          : static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - active_start_time_)
                    .count());
  active_task_ = nullptr;
  active_context_->Reset();
  CompleteCommitTask(task, status, latency_ns);
}

void NoFDBBackgroundCommitLane::CompleteCommitTask(
    NoFDBBackgroundTask* task, const Status& status, uint64_t latency_ns) {
  if (task == nullptr) {
    return;
  }

  task->status = status;
  task->state = status.ok() ? NoFDBBackgroundTaskState::kDone
                            : NoFDBBackgroundTaskState::kFailed;
  if (task->commit.owner_task != nullptr) {
    task->commit.owner_task->status = status;
    task->commit.owner_task->state =
        status.ok() ? NoFDBBackgroundTaskState::kDone
                    : NoFDBBackgroundTaskState::kFailed;
  }
  if (!status.ok()) {
    SetFatalError(status);
  }
  if (stats_ != nullptr) {
    stats_->RecordTaskCompleted(NoFDBBackgroundTaskKind::kMetadataCommit,
                                status.ok());
    stats_->RecordCommitApplied(task->commit.source_kind, status.ok(),
                                latency_ns);
    stats_->RecordTaskReleased(NoFDBBackgroundTaskKind::kMetadataCommit);
  }
  if (task_pool_ != nullptr) {
    task_pool_->Release(task);
  }
}

bool NoFDBBackgroundCommitLane::PopNextTask(NoFDBBackgroundTask** task,
                                            uint32_t* depth_after_pop) {
  if (task == nullptr) {
    return false;
  }
  *task = nullptr;
  const uint32_t inbox_count = static_cast<uint32_t>(inboxes_.size());
  if (inbox_count == 0) {
    return false;
  }

  uint32_t start = scan_cursor_.load(std::memory_order_relaxed);
  for (uint32_t i = 0; i < inbox_count; ++i) {
    const uint32_t inbox_id = (start + i) % inbox_count;
    if (inboxes_[inbox_id]->TryPop(task, depth_after_pop)) {
      scan_cursor_.store((inbox_id + 1) % inbox_count,
                         std::memory_order_relaxed);
      return true;
    }
  }
  return false;
}

void NoFDBBackgroundCommitLane::SetFatalError(const Status& status) {
  if (status.ok()) {
    return;
  }
  std::lock_guard<std::mutex> lock(mutex_);
  if (fatal_error_.ok()) {
    fatal_error_ = status;
  }
}

}  // namespace ROCKSDB_NAMESPACE
