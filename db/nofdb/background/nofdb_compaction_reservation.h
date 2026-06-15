#ifndef NOFDB_COMPACTION_RESERVATION_H
#define NOFDB_COMPACTION_RESERVATION_H

#include <cstdint>
#include <mutex>
#include <vector>

#include "db/dbformat.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Comparator;
class NoFDBCompactionPlan;
struct SSMetaData;

struct NoFDBCompactionReservation {
  uint64_t reservation_id = 0;
  uint32_t worker_id = 0;
  uint64_t task_id = 0;
  uint8_t source_level = 0;
  uint8_t output_level = 0;
  bool active = false;

  void Reset();
};

class NoFDBCompactionReservationTable {
 public:
  NoFDBCompactionReservationTable() = default;
  NoFDBCompactionReservationTable(const NoFDBCompactionReservationTable&) =
      delete;
  NoFDBCompactionReservationTable& operator=(
      const NoFDBCompactionReservationTable&) = delete;

  Status TryReserve(uint32_t worker_id, uint64_t task_id,
                    const NoFDBCompactionPlan& plan,
                    const Comparator* user_comparator,
                    NoFDBCompactionReservation* reservation);
  bool Validate(const NoFDBCompactionReservation& reservation) const;
  void Release(NoFDBCompactionReservation* reservation);
  void Clear();
  uint32_t ActiveReservationCount() const;

 private:
  struct Entry {
    uint64_t reservation_id = 0;
    uint32_t worker_id = 0;
    uint64_t task_id = 0;
    uint8_t source_level = 0;
    uint8_t output_level = 0;
    InternalKey smallest;
    InternalKey largest;
    std::vector<SSMetaData*> inputs;
  };

  static bool ExactInputConflict(const Entry& entry,
                                 const NoFDBCompactionPlan& plan);
  static bool LevelRangesMayConflict(const Entry& entry,
                                     const NoFDBCompactionPlan& plan);
  static bool RangeOverlaps(const Entry& entry,
                            const NoFDBCompactionPlan& plan,
                            const Comparator* user_comparator);

  mutable std::mutex mutex_;
  std::vector<Entry> active_;
  uint64_t next_reservation_id_ = 1;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_COMPACTION_RESERVATION_H
