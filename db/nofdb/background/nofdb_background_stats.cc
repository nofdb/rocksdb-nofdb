#include "db/nofdb/background/nofdb_background_stats.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint64_t LoadRelaxed(const std::atomic<uint64_t>& value) {
  return value.load(std::memory_order_relaxed);
}

void StoreZero(std::atomic<uint64_t>* value) {
  value->store(0, std::memory_order_relaxed);
}

}  // namespace

void NoFDBBackgroundStats::ResetStartup(
    const std::vector<int>& worker_core_ids) {
  std::lock_guard<std::mutex> lock(mutex_);
  startup_ = NoFDBBackgroundStartupStats();
  startup_.worker_count = static_cast<uint32_t>(worker_core_ids.size());
  startup_.worker_core_ids = worker_core_ids;
}

void NoFDBBackgroundStats::RecordWorkerStarted(bool affinity_success) {
  std::lock_guard<std::mutex> lock(mutex_);
  ++startup_.started_workers;
  if (!affinity_success) {
    ++startup_.affinity_failures;
    startup_.affinity_success = false;
  }
}

void NoFDBBackgroundStats::RecordWorkerStopped() {
  std::lock_guard<std::mutex> lock(mutex_);
  ++startup_.stopped_workers;
}

NoFDBBackgroundStartupStats NoFDBBackgroundStats::SnapshotStartup() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return startup_;
}

void NoFDBBackgroundStats::ResetRuntime() {
  for (auto& stats : task_stats_) {
    StoreZero(&stats.allocated);
    StoreZero(&stats.pool_exhausted);
    StoreZero(&stats.enqueued);
    StoreZero(&stats.dequeued);
    StoreZero(&stats.completed);
    StoreZero(&stats.failed);
    StoreZero(&stats.released);
    StoreZero(&stats.queue_full);
    StoreZero(&stats.max_queue_depth);
  }
  for (auto& stats : commit_stats_) {
    StoreZero(&stats.enqueued);
    StoreZero(&stats.applied);
    StoreZero(&stats.failed);
    StoreZero(&stats.latency_ns_sum);
    StoreZero(&stats.latency_ns_max);
  }
  StoreZero(&worker_idle_loops_);
  StoreZero(&worker_task_steps_);
}

void NoFDBBackgroundStats::RecordTaskAllocated(
    NoFDBBackgroundTaskKind kind) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].allocated.fetch_add(
      1, std::memory_order_relaxed);
}

void NoFDBBackgroundStats::RecordTaskPoolExhausted(
    NoFDBBackgroundTaskKind kind) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].pool_exhausted.fetch_add(
      1, std::memory_order_relaxed);
}

void NoFDBBackgroundStats::RecordTaskEnqueued(NoFDBBackgroundTaskKind kind,
                                              uint32_t queue_depth) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].enqueued.fetch_add(
      1, std::memory_order_relaxed);
  UpdateMaxQueueDepth(kind, queue_depth);
}

void NoFDBBackgroundStats::RecordTaskDequeued(NoFDBBackgroundTaskKind kind,
                                              uint32_t queue_depth) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].dequeued.fetch_add(
      1, std::memory_order_relaxed);
  UpdateMaxQueueDepth(kind, queue_depth);
}

void NoFDBBackgroundStats::RecordTaskCompleted(NoFDBBackgroundTaskKind kind,
                                               bool ok) {
  AtomicTaskStats& stats = task_stats_[NoFDBBackgroundTaskKindIndex(kind)];
  stats.completed.fetch_add(1, std::memory_order_relaxed);
  if (!ok) {
    stats.failed.fetch_add(1, std::memory_order_relaxed);
  }
}

void NoFDBBackgroundStats::RecordTaskReleased(NoFDBBackgroundTaskKind kind) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].released.fetch_add(
      1, std::memory_order_relaxed);
}

void NoFDBBackgroundStats::RecordTaskQueueFull(NoFDBBackgroundTaskKind kind) {
  task_stats_[NoFDBBackgroundTaskKindIndex(kind)].queue_full.fetch_add(
      1, std::memory_order_relaxed);
}

void NoFDBBackgroundStats::RecordCommitEnqueued(
    NoFDBBackgroundTaskKind source_kind, uint32_t queue_depth) {
  commit_stats_[NoFDBBackgroundTaskKindIndex(source_kind)].enqueued.fetch_add(
      1, std::memory_order_relaxed);
  UpdateMaxQueueDepth(NoFDBBackgroundTaskKind::kMetadataCommit, queue_depth);
}

void NoFDBBackgroundStats::RecordCommitApplied(
    NoFDBBackgroundTaskKind source_kind, bool ok, uint64_t latency_ns) {
  AtomicCommitStats& stats =
      commit_stats_[NoFDBBackgroundTaskKindIndex(source_kind)];
  stats.applied.fetch_add(1, std::memory_order_relaxed);
  stats.latency_ns_sum.fetch_add(latency_ns, std::memory_order_relaxed);
  uint64_t cur = stats.latency_ns_max.load(std::memory_order_relaxed);
  while (cur < latency_ns &&
         !stats.latency_ns_max.compare_exchange_weak(
             cur, latency_ns, std::memory_order_relaxed,
             std::memory_order_relaxed)) {
  }
  if (!ok) {
    stats.failed.fetch_add(1, std::memory_order_relaxed);
  }
}

void NoFDBBackgroundStats::RecordWorkerIdleLoop() {
  worker_idle_loops_.fetch_add(1, std::memory_order_relaxed);
}

void NoFDBBackgroundStats::RecordWorkerTaskStep() {
  worker_task_steps_.fetch_add(1, std::memory_order_relaxed);
}

NoFDBBackgroundRuntimeStats NoFDBBackgroundStats::SnapshotRuntime() const {
  NoFDBBackgroundRuntimeStats snapshot;
  for (size_t i = 0; i < NoFDBBackgroundRuntimeStats::kTaskKindCount; ++i) {
    const AtomicTaskStats& src = task_stats_[i];
    NoFDBBackgroundTaskKindSnapshot& dst = snapshot.task[i];
    dst.allocated = LoadRelaxed(src.allocated);
    dst.pool_exhausted = LoadRelaxed(src.pool_exhausted);
    dst.enqueued = LoadRelaxed(src.enqueued);
    dst.dequeued = LoadRelaxed(src.dequeued);
    dst.completed = LoadRelaxed(src.completed);
    dst.failed = LoadRelaxed(src.failed);
    dst.released = LoadRelaxed(src.released);
    dst.queue_full = LoadRelaxed(src.queue_full);
    dst.max_queue_depth = LoadRelaxed(src.max_queue_depth);

    const AtomicCommitStats& commit_src = commit_stats_[i];
    NoFDBBackgroundCommitKindSnapshot& commit_dst = snapshot.commit[i];
    commit_dst.enqueued = LoadRelaxed(commit_src.enqueued);
    commit_dst.applied = LoadRelaxed(commit_src.applied);
    commit_dst.failed = LoadRelaxed(commit_src.failed);
    commit_dst.latency_ns_sum = LoadRelaxed(commit_src.latency_ns_sum);
    commit_dst.latency_ns_max = LoadRelaxed(commit_src.latency_ns_max);
  }
  snapshot.worker_idle_loops = LoadRelaxed(worker_idle_loops_);
  snapshot.worker_task_steps = LoadRelaxed(worker_task_steps_);
  return snapshot;
}

void NoFDBBackgroundStats::UpdateMaxQueueDepth(
    NoFDBBackgroundTaskKind kind, uint32_t depth) {
  std::atomic<uint64_t>& max_depth =
      task_stats_[NoFDBBackgroundTaskKindIndex(kind)].max_queue_depth;
  uint64_t cur = max_depth.load(std::memory_order_relaxed);
  while (cur < depth &&
         !max_depth.compare_exchange_weak(cur, depth,
                                          std::memory_order_relaxed,
                                          std::memory_order_relaxed)) {
  }
}

}  // namespace ROCKSDB_NAMESPACE
