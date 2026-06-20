#ifndef NOFDB_RECLAIM_TASK_H
#define NOFDB_RECLAIM_TASK_H

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundService;
struct NoFDBBackgroundTask;
class NoFDBBackgroundIO;
struct NoFDBForegroundOwnerState;
class NoFDBImpl;
class NoFDBWAL;

class NoFDBWALReclaimTask {
 public:
  NoFDBWALReclaimTask() = default;
  NoFDBWALReclaimTask(const NoFDBWALReclaimTask&) = delete;
  NoFDBWALReclaimTask& operator=(const NoFDBWALReclaimTask&) = delete;

  void Init(uint32_t worker_id, NoFDBBackgroundService* service);
  Status Start(NoFDBImpl* db, NoFDBForegroundOwnerState* owner,
               uint64_t mem_epoch_id);
  bool Advance(NoFDBBackgroundIO* io);
  bool active() const { return state_ != State::kIdle; }
  bool done() const { return state_ == State::kDone; }
  Status status() const { return status_; }
  void Reset();

 private:
  enum class State : uint8_t {
    kIdle = 0,
    kQueued,
    kCandidateSelected,
    kCompleteReclaim,
    kDone,
    kFailed,
  };

  void Finish(const Status& status);
  void Fail(const Status& status, NoFDBBackgroundIO* io);
  void AbortActiveReclaim();

  uint32_t worker_id_ = 0;
  NoFDBBackgroundService* service_ = nullptr;
  NoFDBImpl* db_ = nullptr;
  NoFDBForegroundOwnerState* owner_ = nullptr;
  NoFDBBackgroundTask* task_ = nullptr;
  NoFDBWAL* active_wal_ = nullptr;
  uint64_t mem_epoch_id_ = 0;
  State state_ = State::kIdle;
  Status status_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_RECLAIM_TASK_H
