#ifndef NOFDB_BACKGROUND_STATS_H
#define NOFDB_BACKGROUND_STATS_H

#include <array>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <vector>

#include "db/nofdb/background/nofdb_background_task.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBBackgroundStartupStats {
  uint32_t worker_count = 0;
  uint32_t started_workers = 0;
  uint32_t stopped_workers = 0;
  uint32_t affinity_failures = 0;
  bool affinity_success = true;
  std::vector<int> worker_core_ids;
};

struct NoFDBBackgroundTaskKindSnapshot {
  uint64_t allocated = 0;
  uint64_t pool_exhausted = 0;
  uint64_t enqueued = 0;
  uint64_t dequeued = 0;
  uint64_t completed = 0;
  uint64_t failed = 0;
  uint64_t released = 0;
  uint64_t queue_full = 0;
  uint64_t max_queue_depth = 0;
};

struct NoFDBBackgroundCommitKindSnapshot {
  uint64_t enqueued = 0;
  uint64_t applied = 0;
  uint64_t failed = 0;
  uint64_t latency_ns_sum = 0;
  uint64_t latency_ns_max = 0;
};

struct NoFDBBackgroundRuntimeStats {
  static constexpr size_t kTaskKindCount =
      static_cast<size_t>(NoFDBBackgroundTaskKind::kCount);

  std::array<NoFDBBackgroundTaskKindSnapshot, kTaskKindCount> task{};
  std::array<NoFDBBackgroundCommitKindSnapshot, kTaskKindCount> commit{};
  uint64_t worker_idle_loops = 0;
  uint64_t worker_task_steps = 0;
};

class NoFDBBackgroundStats {
 public:
  void ResetStartup(const std::vector<int>& worker_core_ids);
  void RecordWorkerStarted(bool affinity_success);
  void RecordWorkerStopped();
  NoFDBBackgroundStartupStats SnapshotStartup() const;

  void ResetRuntime();
  void RecordTaskAllocated(NoFDBBackgroundTaskKind kind);
  void RecordTaskPoolExhausted(NoFDBBackgroundTaskKind kind);
  void RecordTaskEnqueued(NoFDBBackgroundTaskKind kind, uint32_t queue_depth);
  void RecordTaskDequeued(NoFDBBackgroundTaskKind kind, uint32_t queue_depth);
  void RecordTaskCompleted(NoFDBBackgroundTaskKind kind, bool ok);
  void RecordTaskReleased(NoFDBBackgroundTaskKind kind);
  void RecordTaskQueueFull(NoFDBBackgroundTaskKind kind);
  void RecordCommitEnqueued(NoFDBBackgroundTaskKind source_kind,
                            uint32_t queue_depth);
  void RecordCommitApplied(NoFDBBackgroundTaskKind source_kind, bool ok,
                           uint64_t latency_ns = 0);
  void RecordWorkerIdleLoop();
  void RecordWorkerTaskStep();
  NoFDBBackgroundRuntimeStats SnapshotRuntime() const;

 private:
  struct AtomicTaskStats {
    std::atomic<uint64_t> allocated{0};
    std::atomic<uint64_t> pool_exhausted{0};
    std::atomic<uint64_t> enqueued{0};
    std::atomic<uint64_t> dequeued{0};
    std::atomic<uint64_t> completed{0};
    std::atomic<uint64_t> failed{0};
    std::atomic<uint64_t> released{0};
    std::atomic<uint64_t> queue_full{0};
    std::atomic<uint64_t> max_queue_depth{0};
  };

  struct AtomicCommitStats {
    std::atomic<uint64_t> enqueued{0};
    std::atomic<uint64_t> applied{0};
    std::atomic<uint64_t> failed{0};
    std::atomic<uint64_t> latency_ns_sum{0};
    std::atomic<uint64_t> latency_ns_max{0};
  };

  void UpdateMaxQueueDepth(NoFDBBackgroundTaskKind kind, uint32_t depth);

  mutable std::mutex mutex_;
  NoFDBBackgroundStartupStats startup_;
  std::array<AtomicTaskStats, NoFDBBackgroundRuntimeStats::kTaskKindCount>
      task_stats_;
  std::array<AtomicCommitStats, NoFDBBackgroundRuntimeStats::kTaskKindCount>
      commit_stats_;
  std::atomic<uint64_t> worker_idle_loops_{0};
  std::atomic<uint64_t> worker_task_steps_{0};
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_STATS_H
