#ifndef NOFDB_BACKGROUND_TASK_H
#define NOFDB_BACKGROUND_TASK_H

#include <cstdint>
#include <limits>
#include <mutex>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBVersionEdit;
class NoFDBVersionSet;
class SpinLock;
struct NoFDBBackgroundTask;

enum class NoFDBBackgroundTaskKind : uint8_t {
  kFlushEpoch = 0,
  kL0Compaction,
  kLNCompaction,
  kL0Reclaim,
  kLNReclaim,
  kWALReclaim,
  kMetadataCommit,
  kCount,
};

enum class NoFDBBackgroundTaskPriority : uint8_t {
  kNormal = 0,
  kUrgent,
};

enum class NoFDBBackgroundTaskState : uint8_t {
  kFree = 0,
  kQueued,
  kRunning,
  kWaitingCommit,
  kDone,
  kFailed,
};

const char* NoFDBBackgroundTaskKindName(NoFDBBackgroundTaskKind kind);
size_t NoFDBBackgroundTaskKindIndex(NoFDBBackgroundTaskKind kind);

struct NoFDBBackgroundCommitPayload {
  NoFDBVersionSet* versions = nullptr;
  NoFDBVersionEdit* edit = nullptr;
  SpinLock* version_ref_lock = nullptr;
  NoFDBBackgroundTask* owner_task = nullptr;
  NoFDBBackgroundTaskKind source_kind = NoFDBBackgroundTaskKind::kMetadataCommit;

  void Clear();
  bool Valid() const;
};

struct NoFDBBackgroundTask {
  static constexpr uint64_t kInvalidTaskId =
      std::numeric_limits<uint64_t>::max();

  uint64_t task_id = kInvalidTaskId;
  NoFDBBackgroundTaskKind kind = NoFDBBackgroundTaskKind::kCount;
  NoFDBBackgroundTaskPriority priority = NoFDBBackgroundTaskPriority::kNormal;
  NoFDBBackgroundTaskState state = NoFDBBackgroundTaskState::kFree;
  Status status;
  uint32_t assigned_worker = std::numeric_limits<uint32_t>::max();
  uint64_t owner_id = 0;
  uint64_t epoch_id = 0;
  NoFDBBackgroundCommitPayload commit;

  void ResetForUse(uint64_t new_task_id, NoFDBBackgroundTaskKind new_kind,
                   NoFDBBackgroundTaskPriority new_priority);
  void ResetToFree();
};

class NoFDBBackgroundTaskPool {
 public:
  NoFDBBackgroundTaskPool() = default;
  NoFDBBackgroundTaskPool(const NoFDBBackgroundTaskPool&) = delete;
  NoFDBBackgroundTaskPool& operator=(const NoFDBBackgroundTaskPool&) = delete;

  Status Init(uint32_t capacity);
  Status Allocate(NoFDBBackgroundTaskKind kind,
                  NoFDBBackgroundTaskPriority priority,
                  NoFDBBackgroundTask** task);
  void Release(NoFDBBackgroundTask* task);
  uint32_t capacity() const;
  uint32_t free_count() const;

 private:
  mutable std::mutex mutex_;
  std::vector<NoFDBBackgroundTask> tasks_;
  std::vector<NoFDBBackgroundTask*> free_tasks_;
  uint64_t next_task_id_ = 1;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_TASK_H
