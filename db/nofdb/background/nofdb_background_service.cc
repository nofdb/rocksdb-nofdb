#include "db/nofdb/background/nofdb_background_service.h"

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <utility>

#include "db/nofdb/background/nofdb_background_worker.h"
#include "db/nofdb/nofdb_impl.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint64_t NoFDBBackgroundNowMicros() {
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}

bool NoFDBEval11BackgroundServiceTraceEnabled() {
  const char* value = std::getenv("NOFDB_EVAL11_TRACE_FOREGROUND");
  return value != nullptr &&
         (std::strcmp(value, "1") == 0 || std::strcmp(value, "true") == 0 ||
          std::strcmp(value, "TRUE") == 0 || std::strcmp(value, "yes") == 0 ||
          std::strcmp(value, "YES") == 0);
}

}  // namespace

NoFDBBackgroundService::NoFDBBackgroundService(
    const NoFDBBackgroundConfig& config, uint8_t nofdb_node_id)
    : config_(config), nofdb_node_id_(nofdb_node_id) {}

NoFDBBackgroundService::~NoFDBBackgroundService() { DrainAndStop(); }

Status NoFDBBackgroundService::Start() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (started_) {
    return Status::OK();
  }

  Status s = config_.Validate();
  if (!s.ok()) {
    return s;
  }

  workers_.clear();
  workers_.reserve(config_.worker_count);
  stats_.ResetStartup(config_.worker_core_ids);
  stats_.ResetRuntime();
  fatal_error_ = Status::OK();
  compaction_reservations_.Clear();
  l0_compaction_requested_.store(false, std::memory_order_release);
  last_foreground_pressure_us_.store(NoFDBBackgroundNowMicros(),
                                     std::memory_order_release);
  last_l0_idle_compaction_request_us_.store(0, std::memory_order_release);

  s = task_pool_.Init(config_.task_pool_capacity);
  if (!s.ok()) {
    return s;
  }
  s = commit_lane_.Init(config_.worker_count, config_.commit_queue_capacity,
                        &task_pool_, &stats_);
  if (!s.ok()) {
    return s;
  }

  NoFDBBackgroundIOConfig io_config;
  io_config.io_pool_capacity = config_.io_pool_capacity;
  io_config.read_window_dma_buffer_count =
      config_.io_read_window_dma_buffer_count;
  io_config.read_window_dma_buffer_size =
      config_.io_read_window_dma_buffer_size;
  io_config.output_sstable_dma_buffer_count =
      config_.io_output_sstable_dma_buffer_count;
  io_config.output_sstable_dma_buffer_size =
      config_.io_output_sstable_dma_buffer_size;
  io_config.dma_buffer_alignment = config_.io_dma_buffer_alignment;

  for (uint32_t i = 0; i < config_.worker_count; ++i) {
    const bool main_worker = IsMainWorker(i);
    std::unique_ptr<NoFDBBackgroundWorker> worker(
        new NoFDBBackgroundWorker(i, config_.worker_core_ids[i],
                                  config_.require_worker_affinity,
                                  nofdb_node_id_, io_config, main_worker,
                                  &stats_, this));
    s = worker->Start();
    if (!s.ok()) {
      for (auto& started_worker : workers_) {
        started_worker->RequestStop();
      }
      for (auto& started_worker : workers_) {
        started_worker->Join();
      }
      workers_.clear();
      commit_lane_.DrainAndStop();
      return s;
    }
    workers_.push_back(std::move(worker));
  }

  started_ = true;
  return Status::OK();
}

void NoFDBBackgroundService::DrainAndStop() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& worker : workers_) {
      worker->RequestStop();
    }
  }

  for (auto& worker : workers_) {
    worker->Join();
  }
  commit_lane_.DrainAndStop();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    workers_.clear();
    started_ = false;
    compaction_reservations_.Clear();
    l0_compaction_requested_.store(false, std::memory_order_release);
    last_l0_idle_compaction_request_us_.store(0, std::memory_order_release);
  }
}

void NoFDBBackgroundService::AttachDB(NoFDBImpl* db) {
  std::lock_guard<std::mutex> lock(mutex_);
  db_ = db;
}

bool NoFDBBackgroundService::started() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return started_;
}

uint32_t NoFDBBackgroundService::worker_count() const {
  return config_.worker_count;
}

NoFDBBackgroundStartupStats
NoFDBBackgroundService::SnapshotStartupStats() const {
  return stats_.SnapshotStartup();
}

NoFDBBackgroundRuntimeStats
NoFDBBackgroundService::SnapshotRuntimeStats() const {
  return stats_.SnapshotRuntime();
}

Status NoFDBBackgroundService::fatal_error() const {
  Status local_error;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    local_error = fatal_error_;
  }
  if (!local_error.ok()) {
    return local_error;
  }
  return commit_lane_.fatal_error();
}

NoFDBImpl* NoFDBBackgroundService::db() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return db_;
}

Status NoFDBBackgroundService::AllocateTask(
    NoFDBBackgroundTaskKind kind, NoFDBBackgroundTaskPriority priority,
    NoFDBBackgroundTask** task) {
  Status s = fatal_error();
  if (!s.ok()) {
    return s;
  }
  s = task_pool_.Allocate(kind, priority, task);
  if (s.ok()) {
    stats_.RecordTaskAllocated(kind);
  } else if (s.IsBusy()) {
    stats_.RecordTaskPoolExhausted(kind);
  }
  return s;
}

void NoFDBBackgroundService::CompleteTask(NoFDBBackgroundTask* task,
                                          const Status& status) {
  if (task == nullptr) {
    return;
  }
  const NoFDBBackgroundTaskKind kind = task->kind;
  task->status = status;
  task->state = status.ok() ? NoFDBBackgroundTaskState::kDone
                            : NoFDBBackgroundTaskState::kFailed;
  stats_.RecordTaskCompleted(kind, status.ok());
  stats_.RecordTaskReleased(kind);
  task_pool_.Release(task);
}

void NoFDBBackgroundService::SetFatalError(const Status& status) {
  if (status.ok()) {
    return;
  }
  std::lock_guard<std::mutex> lock(mutex_);
  if (fatal_error_.ok()) {
    fatal_error_ = status;
    if (NoFDBEval11BackgroundServiceTraceEnabled()) {
      std::cerr << "[nofdb-eval11-background] fatal_error service="
                << static_cast<const void*>(this)
                << " db=" << static_cast<const void*>(db_)
                << " status=" << status.ToString() << '\n';
    }
  }
}

Status NoFDBBackgroundService::SubmitMetadataCommit(
    uint32_t producer_worker_id, NoFDBBackgroundTask* task) {
  if (task == nullptr) {
    return Status::InvalidArgument("NoFDB background task is null");
  }
  Status s = fatal_error();
  if (!s.ok()) {
    return s;
  }
  if (task->kind != NoFDBBackgroundTaskKind::kMetadataCommit) {
    return Status::InvalidArgument(
        "NoFDB background service only accepts metadata commit handoff");
  }
  return commit_lane_.Enqueue(producer_worker_id, task);
}

bool NoFDBBackgroundService::RunMetadataCommitBudget(uint32_t worker_id,
                                                     uint32_t budget,
                                                     NoFDBBackgroundIO* io,
                                                     uint32_t* completed) {
  if (!IsMainWorker(worker_id)) {
    if (completed != nullptr) {
      *completed = 0;
    }
    return false;
  }
  return commit_lane_.RunCommitBudget(worker_id, budget, io, completed);
}

bool NoFDBBackgroundService::HasMetadataCommitWork(uint32_t worker_id) const {
  return IsMainWorker(worker_id) && commit_lane_.HasPendingWork();
}

bool NoFDBBackgroundService::IsMainWorker(uint32_t worker_id) const {
  return worker_id == 0;
}

bool NoFDBBackgroundService::WorkerOwnsForegroundOwner(
    uint32_t worker_id, uint32_t owner_id) const {
  return config_.worker_count != 0 &&
         worker_id == owner_id % config_.worker_count;
}

NoFDBCompactionReservationTable*
NoFDBBackgroundService::compaction_reservations() {
  return &compaction_reservations_;
}

const NoFDBCompactionReservationTable*
NoFDBBackgroundService::compaction_reservations() const {
  return &compaction_reservations_;
}

void NoFDBBackgroundService::RequestL0Compaction() {
  l0_compaction_requested_.store(true, std::memory_order_release);
}

bool NoFDBBackgroundService::L0CompactionRequested() const {
  return l0_compaction_requested_.load(std::memory_order_acquire);
}

void NoFDBBackgroundService::ClearL0CompactionRequest() {
  l0_compaction_requested_.store(false, std::memory_order_release);
}

void NoFDBBackgroundService::RecordForegroundPressure(bool has_pressure) {
  if (!has_pressure) {
    return;
  }
  last_foreground_pressure_us_.store(NoFDBBackgroundNowMicros(),
                                     std::memory_order_release);
}

bool NoFDBBackgroundService::MaybeRequestL0IdleCompaction() {
  if (!NoFDBConfig::enable_l0_idle_compaction) {
    return false;
  }
  if (L0CompactionRequested()) {
    return false;
  }

  const uint64_t now_us = NoFDBBackgroundNowMicros();
  const uint64_t last_pressure_us =
      last_foreground_pressure_us_.load(std::memory_order_acquire);
  if (last_pressure_us != 0 &&
      now_us - last_pressure_us <
          NoFDBConfig::l0_idle_compaction_idle_window_us) {
    return false;
  }
  const uint64_t last_request_us =
      last_l0_idle_compaction_request_us_.load(std::memory_order_acquire);
  if (last_request_us != 0 &&
      now_us - last_request_us <
          NoFDBConfig::l0_idle_compaction_cooldown_us) {
    return false;
  }

  NoFDBImpl* local_db = db();
  if (local_db == nullptr || local_db->versions_ == nullptr) {
    return false;
  }

  MutexLock lock(&local_db->mutex_);
  if (!local_db->bg_error_.ok() || local_db->shutdown_ ||
      local_db->versions_->OnlyNeedDeletes(0) ||
      !local_db->versions_->ShouldRequestL0IdleCompaction()) {
    return false;
  }

  RequestL0Compaction();
  last_l0_idle_compaction_request_us_.store(now_us,
                                            std::memory_order_release);
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
