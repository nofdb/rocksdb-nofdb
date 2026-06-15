#ifndef NOFDB_BACKGROUND_WORKER_H
#define NOFDB_BACKGROUND_WORKER_H

#include <atomic>
#include <cstdint>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/background/nofdb_background_stats.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundService;
class NoFDBFlushEpochTask;
class NoFDBL0CompactionTask;
class NoFDBL0ReclaimTask;
class NoFDBLNCompactionTask;
class NoFDBLNReclaimTask;

class NoFDBBackgroundWorker {
 public:
  NoFDBBackgroundWorker(uint32_t worker_id, int core_id,
                        bool require_affinity, uint8_t nofdb_node_id,
                        const NoFDBBackgroundIOConfig& io_config,
                        bool main_worker,
                        NoFDBBackgroundStats* stats,
                        NoFDBBackgroundService* service);
  NoFDBBackgroundWorker(const NoFDBBackgroundWorker&) = delete;
  NoFDBBackgroundWorker& operator=(const NoFDBBackgroundWorker&) = delete;
  ~NoFDBBackgroundWorker();

  Status Start();
  void RequestStop();
  void Join();

  bool running() const { return running_.load(std::memory_order_acquire); }
  uint32_t worker_id() const { return worker_id_; }
  int core_id() const { return core_id_; }

 private:
  void ThreadMain(std::promise<Status> start_status);
  bool AdvanceL0Tasks(bool allow_start);
  bool AdvanceLNTasks(bool allow_start);
  bool AdvanceFlushTasks(bool allow_start);
  bool AdvanceMetadataCommitTasks(uint32_t budget);
  bool HasLocalL0Work() const;
  bool HasLocalLNWork() const;
  bool HasLocalFlushWork() const;
  bool HasFlushTaskWaitingForL0Space() const;
  bool HasAssignedSealedEpochs() const;
  bool HasForegroundDrainWork() const;

  const uint32_t worker_id_;
  const int core_id_;
  const bool require_affinity_;
  const uint8_t nofdb_node_id_;
  const NoFDBBackgroundIOConfig io_config_;
  const bool main_worker_;
  NoFDBBackgroundStats* const stats_;
  NoFDBBackgroundService* const service_;
  std::atomic<bool> stop_requested_{false};
  std::atomic<bool> running_{false};
  std::thread thread_;
  std::unique_ptr<NoFDBBackgroundIO> io_;
  std::unique_ptr<NoFDBL0CompactionTask> l0_compaction_task_;
  std::unique_ptr<NoFDBL0ReclaimTask> l0_reclaim_task_;
  std::unique_ptr<NoFDBLNCompactionTask> ln_compaction_task_;
  std::unique_ptr<NoFDBLNReclaimTask> ln_reclaim_task_;
  std::vector<std::unique_ptr<NoFDBFlushEpochTask>> flush_tasks_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_WORKER_H
