#include "db/nofdb/background/nofdb_background_worker.h"

#include <string>
#include <utility>

#include "db/nofdb/background/nofdb_background_core_affinity.h"
#include "db/nofdb/background/nofdb_flush_task.h"
#include "db/nofdb/background/nofdb_l0_compaction_task.h"
#include "db/nofdb/background/nofdb_ln_compaction_task.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

NoFDBBackgroundWorker::NoFDBBackgroundWorker(
    uint32_t worker_id, int core_id, bool require_affinity,
    uint8_t nofdb_node_id, const NoFDBBackgroundIOConfig& io_config,
    bool main_worker,
    NoFDBBackgroundStats* stats, NoFDBBackgroundService* service)
    : worker_id_(worker_id),
      core_id_(core_id),
      require_affinity_(require_affinity),
      nofdb_node_id_(nofdb_node_id),
      io_config_(io_config),
      main_worker_(main_worker),
      stats_(stats),
      service_(service) {}

NoFDBBackgroundWorker::~NoFDBBackgroundWorker() {
  RequestStop();
  Join();
}

Status NoFDBBackgroundWorker::Start() {
  if (thread_.joinable()) {
    return Status::InvalidArgument("NoFDB background worker already started");
  }

  stop_requested_.store(false, std::memory_order_release);
  std::promise<Status> start_status;
  std::future<Status> start_future = start_status.get_future();
  thread_ = std::thread(&NoFDBBackgroundWorker::ThreadMain, this,
                        std::move(start_status));

  Status s = start_future.get();
  if (!s.ok()) {
    RequestStop();
    Join();
  }
  return s;
}

void NoFDBBackgroundWorker::RequestStop() {
  stop_requested_.store(true, std::memory_order_release);
}

void NoFDBBackgroundWorker::Join() {
  if (thread_.joinable()) {
    thread_.join();
  }
}

void NoFDBBackgroundWorker::ThreadMain(std::promise<Status> start_status) {
  NoFDBSetCurrentThreadName("nofdb_bg_poll");

  std::string affinity_error;
  Status affinity_status =
      NoFDBBindCurrentThreadToCore(core_id_, &affinity_error);
  if (!affinity_status.ok() && require_affinity_) {
    start_status.set_value(affinity_status);
    return;
  }

  io_.reset(new NoFDBBackgroundIO(nofdb_node_id_, io_config_));
  Status io_status = io_->Prepare();
  if (!io_status.ok()) {
    io_->Cleanup();
    io_.reset();
    start_status.set_value(io_status);
    return;
  }

  if (stats_ != nullptr) {
    stats_->RecordWorkerStarted(affinity_status.ok());
  }

  l0_compaction_task_.reset(new NoFDBL0CompactionTask());
  l0_compaction_task_->Init(worker_id_, service_);
  l0_reclaim_task_.reset(new NoFDBL0ReclaimTask());
  l0_reclaim_task_->Init(worker_id_, service_);
  ln_compaction_task_.reset(new NoFDBLNCompactionTask());
  ln_compaction_task_->Init(worker_id_, service_);
  ln_reclaim_task_.reset(new NoFDBLNReclaimTask());
  ln_reclaim_task_->Init(worker_id_, service_);

  flush_tasks_.clear();
  flush_tasks_.reserve(NoFDBConfig::background_flush_task_concurrency_per_worker);
  for (uint32_t i = 0;
       i < NoFDBConfig::background_flush_task_concurrency_per_worker; ++i) {
    std::unique_ptr<NoFDBFlushEpochTask> task(new NoFDBFlushEpochTask());
    task->Init(worker_id_, service_);
    flush_tasks_.push_back(std::move(task));
  }

  running_.store(true, std::memory_order_release);
  start_status.set_value(Status::OK());

  while (true) {
    const bool stop_requested =
        stop_requested_.load(std::memory_order_acquire);
    const bool service_ok =
        service_ == nullptr || service_->fatal_error().ok();
    const bool drain_commit =
        main_worker_ && service_ != nullptr &&
        service_->HasMetadataCommitWork(worker_id_);
    const bool drain_l0 = service_ok && HasLocalL0Work();
    const bool drain_ln = service_ok && HasLocalLNWork();
    const bool drain_flush =
        service_ok && (HasLocalFlushWork() || HasAssignedSealedEpochs());
    if (stop_requested && !drain_commit && !drain_l0 && !drain_ln &&
        !drain_flush) {
      break;
    }

    bool progress = false;
    progress |= io_->Poll(0) > 0;

    // Foreground-visible drain has priority.  Reclaim selection can scan a
    // growing VersionSet, so starting it while sealed epochs or metadata
    // commits are pending can starve the flush pipeline under T6F pressure.
    progress |= AdvanceFlushTasks(service_ok);
    progress |= AdvanceMetadataCommitTasks(4);

    const bool foreground_pressure = HasForegroundDrainWork();
    const bool flush_needs_l0_space = HasFlushTaskWaitingForL0Space();
    if (!foreground_pressure || flush_needs_l0_space) {
      progress |= AdvanceL0Tasks(service_ok);
    }
    if (!foreground_pressure) {
      progress |= AdvanceLNTasks(service_ok);
    }
    progress |= AdvanceMetadataCommitTasks(4);

    if (!progress) {
      if (stats_ != nullptr) {
        stats_->RecordWorkerIdleLoop();
      }
      port::AsmVolatilePause();
    }
  }

  running_.store(false, std::memory_order_release);
  flush_tasks_.clear();
  ln_compaction_task_.reset();
  ln_reclaim_task_.reset();
  l0_compaction_task_.reset();
  l0_reclaim_task_.reset();
  io_->Cleanup();
  io_.reset();
  if (stats_ != nullptr) {
    stats_->RecordWorkerStopped();
  }
}

bool NoFDBBackgroundWorker::AdvanceL0Tasks(bool allow_start) {
  if (io_ == nullptr || service_ == nullptr) {
    return false;
  }
  bool progress = false;
  if (l0_compaction_task_ != nullptr &&
      l0_compaction_task_->Advance(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  if (l0_compaction_task_ != nullptr && !l0_compaction_task_->active() &&
      allow_start && l0_compaction_task_->TryStart(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }

  if (l0_reclaim_task_ != nullptr && l0_reclaim_task_->Advance(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  if (l0_reclaim_task_ != nullptr && !l0_reclaim_task_->active() &&
      allow_start && l0_reclaim_task_->TryStart()) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  return progress;
}

bool NoFDBBackgroundWorker::HasLocalL0Work() const {
  return (l0_reclaim_task_ != nullptr && l0_reclaim_task_->active()) ||
         (l0_compaction_task_ != nullptr && l0_compaction_task_->active());
}

bool NoFDBBackgroundWorker::AdvanceLNTasks(bool allow_start) {
  if (io_ == nullptr || service_ == nullptr) {
    return false;
  }
  bool progress = false;
  if (ln_compaction_task_ != nullptr &&
      ln_compaction_task_->Advance(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  if (ln_compaction_task_ != nullptr && !ln_compaction_task_->active() &&
      allow_start && ln_compaction_task_->TryStart(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }

  if (ln_reclaim_task_ != nullptr && ln_reclaim_task_->Advance(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  if (ln_reclaim_task_ != nullptr && !ln_reclaim_task_->active() &&
      allow_start && ln_reclaim_task_->TryStart()) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }
  return progress;
}

bool NoFDBBackgroundWorker::HasLocalLNWork() const {
  return (ln_reclaim_task_ != nullptr && ln_reclaim_task_->active()) ||
         (ln_compaction_task_ != nullptr && ln_compaction_task_->active());
}

bool NoFDBBackgroundWorker::AdvanceFlushTasks(bool allow_start) {
  if (io_ == nullptr || service_ == nullptr) {
    return false;
  }

  bool progress = false;
  for (auto& task : flush_tasks_) {
    if (task != nullptr && task->Advance(io_.get())) {
      progress = true;
      if (stats_ != nullptr) {
        stats_->RecordWorkerTaskStep();
      }
    }
  }

  if (!allow_start) {
    return progress;
  }

  NoFDBImpl* db = service_->db();
  if (db == nullptr || db->foreground_owner_count_ == 0) {
    return progress;
  }

  for (auto& task : flush_tasks_) {
    if (task == nullptr || task->active()) {
      continue;
    }
    for (uint32_t owner_id = worker_id_; owner_id < db->foreground_owner_count_;
         owner_id += service_->worker_count()) {
      bool owner_already_active = false;
      for (const auto& existing : flush_tasks_) {
        if (existing != nullptr && existing->owns_owner(owner_id)) {
          owner_already_active = true;
          break;
        }
      }
      if (owner_already_active) {
        continue;
      }
      if (task->TryStart(owner_id, io_.get())) {
        progress = true;
        if (stats_ != nullptr) {
          stats_->RecordWorkerTaskStep();
        }
        break;
      }
    }
  }
  return progress;
}

bool NoFDBBackgroundWorker::AdvanceMetadataCommitTasks(uint32_t budget) {
  if (!main_worker_ || service_ == nullptr || io_ == nullptr || budget == 0) {
    return false;
  }

  uint32_t commit_completed = 0;
  if (!service_->RunMetadataCommitBudget(worker_id_, budget, io_.get(),
                                         &commit_completed)) {
    return false;
  }
  if (stats_ != nullptr) {
    for (uint32_t i = 0; i < commit_completed; ++i) {
      stats_->RecordWorkerTaskStep();
    }
  }
  return true;
}

bool NoFDBBackgroundWorker::HasLocalFlushWork() const {
  for (const auto& task : flush_tasks_) {
    if (task != nullptr && task->active()) {
      return true;
    }
  }
  return false;
}

bool NoFDBBackgroundWorker::HasFlushTaskWaitingForL0Space() const {
  for (const auto& task : flush_tasks_) {
    if (task != nullptr && task->needs_l0_space_compaction()) {
      return true;
    }
  }
  return false;
}

bool NoFDBBackgroundWorker::HasAssignedSealedEpochs() const {
  if (service_ == nullptr) {
    return false;
  }
  NoFDBImpl* db = service_->db();
  if (db == nullptr || db->foreground_owner_count_ == 0) {
    return false;
  }
  for (uint32_t owner_id = worker_id_; owner_id < db->foreground_owner_count_;
       owner_id += service_->worker_count()) {
    const NoFDBForegroundOwnerState* owner =
        db->foreground_owners_[owner_id].get();
    if (owner != nullptr && !owner->sealed_epochs.empty()) {
      return true;
    }
  }
  return false;
}

bool NoFDBBackgroundWorker::HasForegroundDrainWork() const {
  if (HasLocalFlushWork() || HasAssignedSealedEpochs()) {
    return true;
  }
  return main_worker_ && service_ != nullptr &&
         service_->HasMetadataCommitWork(worker_id_);
}

}  // namespace ROCKSDB_NAMESPACE
