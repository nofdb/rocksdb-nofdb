#include "db/nofdb/background/nofdb_background_task.h"

#include <cassert>

namespace ROCKSDB_NAMESPACE {

const char* NoFDBBackgroundTaskKindName(NoFDBBackgroundTaskKind kind) {
  switch (kind) {
    case NoFDBBackgroundTaskKind::kFlushEpoch:
      return "FlushEpoch";
    case NoFDBBackgroundTaskKind::kL0Compaction:
      return "L0Compaction";
    case NoFDBBackgroundTaskKind::kLNCompaction:
      return "LNCompaction";
    case NoFDBBackgroundTaskKind::kL0Reclaim:
      return "L0Reclaim";
    case NoFDBBackgroundTaskKind::kLNReclaim:
      return "LNReclaim";
    case NoFDBBackgroundTaskKind::kWALReclaim:
      return "WALReclaim";
    case NoFDBBackgroundTaskKind::kMetadataCommit:
      return "MetadataCommit";
    case NoFDBBackgroundTaskKind::kCount:
    default:
      return "Invalid";
  }
}

size_t NoFDBBackgroundTaskKindIndex(NoFDBBackgroundTaskKind kind) {
  const size_t index = static_cast<size_t>(kind);
  assert(index < static_cast<size_t>(NoFDBBackgroundTaskKind::kCount));
  return index;
}

void NoFDBBackgroundCommitPayload::Clear() {
  versions = nullptr;
  edit = nullptr;
  version_ref_lock = nullptr;
  owner_task = nullptr;
  source_kind = NoFDBBackgroundTaskKind::kMetadataCommit;
}

bool NoFDBBackgroundCommitPayload::Valid() const {
  return versions != nullptr && edit != nullptr;
}

void NoFDBBackgroundTask::ResetForUse(
    uint64_t new_task_id, NoFDBBackgroundTaskKind new_kind,
    NoFDBBackgroundTaskPriority new_priority) {
  task_id = new_task_id;
  kind = new_kind;
  priority = new_priority;
  state = NoFDBBackgroundTaskState::kQueued;
  status = Status::OK();
  assigned_worker = std::numeric_limits<uint32_t>::max();
  owner_id = 0;
  epoch_id = 0;
  commit.Clear();
}

void NoFDBBackgroundTask::ResetToFree() {
  task_id = kInvalidTaskId;
  kind = NoFDBBackgroundTaskKind::kCount;
  priority = NoFDBBackgroundTaskPriority::kNormal;
  state = NoFDBBackgroundTaskState::kFree;
  status = Status::OK();
  assigned_worker = std::numeric_limits<uint32_t>::max();
  owner_id = 0;
  epoch_id = 0;
  commit.Clear();
}

Status NoFDBBackgroundTaskPool::Init(uint32_t capacity) {
  if (capacity == 0) {
    return Status::InvalidArgument("NoFDB background task pool is empty");
  }

  std::lock_guard<std::mutex> lock(mutex_);
  tasks_.clear();
  free_tasks_.clear();
  tasks_.resize(capacity);
  free_tasks_.reserve(capacity);
  for (uint32_t i = 0; i < capacity; ++i) {
    tasks_[i].ResetToFree();
    free_tasks_.push_back(&tasks_[capacity - 1 - i]);
  }
  next_task_id_ = 1;
  return Status::OK();
}

Status NoFDBBackgroundTaskPool::Allocate(
    NoFDBBackgroundTaskKind kind, NoFDBBackgroundTaskPriority priority,
    NoFDBBackgroundTask** task) {
  if (task == nullptr) {
    return Status::InvalidArgument("NoFDB background task output is null");
  }
  *task = nullptr;
  if (kind == NoFDBBackgroundTaskKind::kCount) {
    return Status::InvalidArgument("invalid NoFDB background task kind");
  }

  std::lock_guard<std::mutex> lock(mutex_);
  if (free_tasks_.empty()) {
    return Status::Busy("NoFDB background task pool exhausted");
  }

  NoFDBBackgroundTask* slot = free_tasks_.back();
  free_tasks_.pop_back();
  slot->ResetForUse(next_task_id_++, kind, priority);
  *task = slot;
  return Status::OK();
}

void NoFDBBackgroundTaskPool::Release(NoFDBBackgroundTask* task) {
  if (task == nullptr) {
    return;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  task->ResetToFree();
  free_tasks_.push_back(task);
}

uint32_t NoFDBBackgroundTaskPool::capacity() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return static_cast<uint32_t>(tasks_.size());
}

uint32_t NoFDBBackgroundTaskPool::free_count() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return static_cast<uint32_t>(free_tasks_.size());
}

}  // namespace ROCKSDB_NAMESPACE
