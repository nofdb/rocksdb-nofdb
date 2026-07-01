#ifndef NOFDB_BACKGROUND_SERVICE_H
#define NOFDB_BACKGROUND_SERVICE_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include "db/nofdb/background/nofdb_background_commit.h"
#include "db/nofdb/background/nofdb_background_config.h"
#include "db/nofdb/background/nofdb_background_stats.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/background/nofdb_compaction_reservation.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundIO;
class NoFDBBackgroundWorker;
class NoFDBImpl;

class NoFDBBackgroundService {
 public:
  NoFDBBackgroundService(const NoFDBBackgroundConfig& config,
                         uint8_t nofdb_node_id);
  NoFDBBackgroundService(const NoFDBBackgroundService&) = delete;
  NoFDBBackgroundService& operator=(const NoFDBBackgroundService&) = delete;
  ~NoFDBBackgroundService();

  Status Start();
  void DrainAndStop();
  void AttachDB(NoFDBImpl* db);

  bool started() const;
  uint32_t worker_count() const;
  NoFDBBackgroundStartupStats SnapshotStartupStats() const;
  NoFDBBackgroundRuntimeStats SnapshotRuntimeStats() const;
  Status fatal_error() const;
  NoFDBImpl* db() const;

  Status AllocateTask(NoFDBBackgroundTaskKind kind,
                      NoFDBBackgroundTaskPriority priority,
                      NoFDBBackgroundTask** task);
  void CompleteTask(NoFDBBackgroundTask* task, const Status& status);
  void SetFatalError(const Status& status);
  Status SubmitMetadataCommit(uint32_t producer_worker_id,
                              NoFDBBackgroundTask* task);
  bool RunMetadataCommitBudget(uint32_t worker_id, uint32_t budget,
                               NoFDBBackgroundIO* io, uint32_t* completed);
  bool HasMetadataCommitWork(uint32_t worker_id) const;
  bool IsMainWorker(uint32_t worker_id) const;
  bool WorkerOwnsForegroundOwner(uint32_t worker_id, uint32_t owner_id) const;
  NoFDBCompactionReservationTable* compaction_reservations();
  const NoFDBCompactionReservationTable* compaction_reservations() const;
  void RequestL0Compaction();
  bool L0CompactionRequested() const;
  void ClearL0CompactionRequest();
  void RecordForegroundPressure(bool has_pressure);
  bool MaybeRequestL0IdleCompaction();

 private:
  const NoFDBBackgroundConfig config_;
  const uint8_t nofdb_node_id_;
  mutable std::mutex mutex_;
  bool started_ = false;
  Status fatal_error_;
  NoFDBImpl* db_ = nullptr;
  NoFDBBackgroundStats stats_;
  NoFDBBackgroundTaskPool task_pool_;
  NoFDBBackgroundCommitLane commit_lane_;
  NoFDBCompactionReservationTable compaction_reservations_;
  std::atomic<bool> l0_compaction_requested_{false};
  std::atomic<uint64_t> last_foreground_pressure_us_{0};
  std::atomic<uint64_t> last_l0_idle_compaction_request_us_{0};
  std::vector<std::unique_ptr<NoFDBBackgroundWorker>> workers_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_SERVICE_H
