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

  flush_task_.reset(new NoFDBFlushEpochTask());
  flush_task_->Init(worker_id_, service_);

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
    const bool drain_l0 = !stop_requested && service_ok && HasLocalL0Work();
    const bool drain_ln = !stop_requested && service_ok && HasLocalLNWork();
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
    if (service_ != nullptr) {
      service_->RecordForegroundPressure(foreground_pressure);
    }
    io_->SetCompactionSubmissionEnabled(!foreground_pressure);
    // Existing compaction/reclaim state machines may keep advancing, but new
    // background range work is not admitted while foreground-visible flush or
    // metadata drain work exists.
    const bool allow_background_range_start =
        !stop_requested && service_ok && !foreground_pressure;
    if (main_worker_ && allow_background_range_start && !HasLocalL0Work() &&
        service_ != nullptr &&
        service_->MaybeRequestL0IdleCompaction()) {
      progress = true;
    }
    progress |= AdvanceRuntimeIndexRebuildTask(allow_background_range_start);
    progress |= AdvanceL0Tasks(allow_background_range_start);
    progress |= AdvanceLNTasks(allow_background_range_start);
    progress |= AdvanceMetadataCommitTasks(4);

    if (!progress) {
      if (stats_ != nullptr) {
        stats_->RecordWorkerIdleLoop();
      }
      port::AsmVolatilePause();
    }
  }

  running_.store(false, std::memory_order_release);
  flush_task_.reset();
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
  if (flush_task_ != nullptr && flush_task_->Advance(io_.get())) {
    progress = true;
    if (stats_ != nullptr) {
      stats_->RecordWorkerTaskStep();
    }
  }

  if (!allow_start) {
    return progress;
  }

  NoFDBImpl* db = service_->db();
  if (db == nullptr || db->foreground_owner_count_ == 0) {
    return progress;
  }

  if (flush_task_ == nullptr || flush_task_->active()) {
    return progress;
  }

  for (uint32_t owner_id = worker_id_; owner_id < db->foreground_owner_count_;
       owner_id += service_->worker_count()) {
    if (flush_task_->TryStart(owner_id, io_.get())) {
      progress = true;
      if (stats_ != nullptr) {
        stats_->RecordWorkerTaskStep();
      }
      break;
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

bool NoFDBBackgroundWorker::AdvanceRuntimeIndexRebuildTask(bool allow_start) {
  if (!main_worker_ || !allow_start || service_ == nullptr) {
    return false;
  }
  NoFDBImpl* db = service_->db();
  if (db == nullptr) {
    return false;
  }
  const auto should_yield = [this]() {
    return stop_requested_.load(std::memory_order_acquire) ||
           service_ == nullptr || !service_->fatal_error().ok() ||
           HasForegroundDrainWork();
  };
  const bool progress =
      db->TryAdvanceRuntimeIndexBackgroundRebuild(worker_id_, should_yield);
  if (progress && stats_ != nullptr) {
    stats_->RecordWorkerTaskStep();
  }
  return progress;
}

bool NoFDBBackgroundWorker::HasLocalFlushWork() const {
  return flush_task_ != nullptr && flush_task_->active();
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
