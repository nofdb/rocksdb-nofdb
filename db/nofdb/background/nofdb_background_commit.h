#ifndef NOFDB_BACKGROUND_COMMIT_H
#define NOFDB_BACKGROUND_COMMIT_H

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <vector>

#include "db/nofdb/background/nofdb_background_commit_inbox.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundStats;
class NoFDBBackgroundTaskPool;
class NoFDBBackgroundIO;
struct NoFDBVersionSetAsyncCommitContext;

class NoFDBBackgroundCommitLane {
 public:
  NoFDBBackgroundCommitLane() = default;
  NoFDBBackgroundCommitLane(const NoFDBBackgroundCommitLane&) = delete;
  NoFDBBackgroundCommitLane& operator=(const NoFDBBackgroundCommitLane&) =
      delete;
  ~NoFDBBackgroundCommitLane();

  Status Init(uint32_t worker_count, uint32_t inbox_capacity,
              NoFDBBackgroundTaskPool* task_pool,
              NoFDBBackgroundStats* stats);
  Status Enqueue(uint32_t producer_worker_id, NoFDBBackgroundTask* task);
  bool RunCommitBudget(uint32_t owner_worker_id, uint32_t budget,
                       NoFDBBackgroundIO* io, uint32_t* completed);
  bool HasPendingWork() const;
  void DrainAndStop();
  Status fatal_error() const;

 private:
  Status StartActiveCommit(uint32_t owner_worker_id,
                           NoFDBBackgroundTask* task, NoFDBBackgroundIO* io);
  Status AdvanceActiveCommit(NoFDBBackgroundIO* io, bool* done);
  void FinishActiveCommit(const Status& status);
  void CompleteCommitTask(NoFDBBackgroundTask* task, const Status& status,
                          uint64_t latency_ns);
  bool PopNextTask(NoFDBBackgroundTask** task, uint32_t* depth_after_pop);
  void SetFatalError(const Status& status);

  mutable std::mutex mutex_;
  std::vector<std::unique_ptr<NoFDBBackgroundCommitInbox>> inboxes_;
  NoFDBBackgroundTaskPool* task_pool_ = nullptr;
  NoFDBBackgroundStats* stats_ = nullptr;
  std::atomic<uint32_t> scan_cursor_{0};
  NoFDBBackgroundTask* active_task_ = nullptr;
  NoFDBVersionSetAsyncCommitContext* active_context_ = nullptr;
  std::chrono::steady_clock::time_point active_start_time_;
  bool initialized_ = false;
  Status fatal_error_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_COMMIT_H
