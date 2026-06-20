#ifndef NOFDB_COMPACTION_PLAN_H
#define NOFDB_COMPACTION_PLAN_H

#include <array>
#include <cstdint>
#include <vector>

#include "db/dbformat.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBVersion;
struct SSMetaData;

class NoFDBCompactionPlan {
 public:
  NoFDBCompactionPlan() = default;
  NoFDBCompactionPlan(const NoFDBCompactionPlan&) = delete;
  NoFDBCompactionPlan& operator=(const NoFDBCompactionPlan&) = delete;
  NoFDBCompactionPlan(NoFDBCompactionPlan&& other) noexcept;
  NoFDBCompactionPlan& operator=(NoFDBCompactionPlan&& other) noexcept;
  ~NoFDBCompactionPlan();

  void Reset();

  bool valid() const;
  bool busy() const { return busy_; }
  uint8_t source_level() const { return source_level_; }
  uint8_t output_level() const { return output_level_; }
  bool trivial_move() const { return trivial_move_; }
  NoFDBVersion* version() const { return version_; }
  const InternalKey& smallest() const { return smallest_; }
  const InternalKey& largest() const { return largest_; }
  const std::vector<SSMetaData*>& inputs(uint8_t input_index) const;
  const std::vector<SSMetaData*>& grandparents() const { return grandparents_; }
  uint64_t input_count() const;

  void SetLevels(uint8_t source_level);
  void SetBusy(bool busy) { busy_ = busy; }
  void SetTrivialMove(bool trivial_move) { trivial_move_ = trivial_move; }
  void SetVersionRefLock(SpinLock* lock) { version_ref_lock_ = lock; }
  void SetVersionRef(NoFDBVersion* version);
  void SetRange(const InternalKey& smallest, const InternalKey& largest);
  std::vector<SSMetaData*>* mutable_inputs(uint8_t input_index);
  std::vector<SSMetaData*>* mutable_grandparents() { return &grandparents_; }

 private:
  void MoveFrom(NoFDBCompactionPlan* other);

  uint8_t source_level_ = 0;
  uint8_t output_level_ = 1;
  bool busy_ = false;
  bool trivial_move_ = false;
  NoFDBVersion* version_ = nullptr;
  SpinLock* version_ref_lock_ = nullptr;
  std::array<std::vector<SSMetaData*>, 2> inputs_;
  std::vector<SSMetaData*> grandparents_;
  InternalKey smallest_;
  InternalKey largest_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_COMPACTION_PLAN_H
