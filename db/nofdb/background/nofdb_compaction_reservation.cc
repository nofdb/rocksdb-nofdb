#include "db/nofdb/background/nofdb_compaction_reservation.h"

#include <algorithm>

#include "db/nofdb/background/nofdb_compaction_plan.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/comparator.h"

namespace ROCKSDB_NAMESPACE {

void NoFDBCompactionReservation::Reset() {
  reservation_id = 0;
  worker_id = 0;
  task_id = 0;
  source_level = 0;
  output_level = 0;
  active = false;
}

Status NoFDBCompactionReservationTable::TryReserve(
    uint32_t worker_id, uint64_t task_id, const NoFDBCompactionPlan& plan,
    const Comparator* user_comparator,
    NoFDBCompactionReservation* reservation) {
  if (reservation == nullptr) {
    return Status::InvalidArgument("NoFDB compaction reservation output is null");
  }
  if (reservation->active) {
    return Status::InvalidArgument(
        "NoFDB compaction reservation handle is already active");
  }
  if (user_comparator == nullptr) {
    return Status::InvalidArgument("NoFDB compaction comparator is null");
  }
  if (!plan.valid()) {
    return Status::Busy("NoFDB compaction plan is not reservable");
  }

  std::lock_guard<std::mutex> lock(mutex_);
  for (const Entry& entry : active_) {
    if (ExactInputConflict(entry, plan) ||
        (LevelRangesMayConflict(entry, plan) &&
         RangeOverlaps(entry, plan, user_comparator))) {
      return Status::Busy("NoFDB compaction reservation conflict");
    }
  }

  Entry entry;
  entry.reservation_id = next_reservation_id_++;
  entry.worker_id = worker_id;
  entry.task_id = task_id;
  entry.source_level = plan.source_level();
  entry.output_level = plan.output_level();
  entry.smallest = plan.smallest();
  entry.largest = plan.largest();
  const std::vector<SSMetaData*>& source_inputs = plan.inputs(0);
  const std::vector<SSMetaData*>& output_inputs = plan.inputs(1);
  entry.inputs.reserve(source_inputs.size() + output_inputs.size());
  entry.inputs.insert(entry.inputs.end(), source_inputs.begin(),
                      source_inputs.end());
  entry.inputs.insert(entry.inputs.end(), output_inputs.begin(),
                      output_inputs.end());
  active_.push_back(entry);

  reservation->reservation_id = entry.reservation_id;
  reservation->worker_id = worker_id;
  reservation->task_id = task_id;
  reservation->source_level = entry.source_level;
  reservation->output_level = entry.output_level;
  reservation->active = true;
  return Status::OK();
}

bool NoFDBCompactionReservationTable::Validate(
    const NoFDBCompactionReservation& reservation) const {
  if (!reservation.active) {
    return false;
  }
  std::lock_guard<std::mutex> lock(mutex_);
  for (const Entry& entry : active_) {
    if (entry.reservation_id == reservation.reservation_id &&
        entry.worker_id == reservation.worker_id &&
        entry.task_id == reservation.task_id &&
        entry.source_level == reservation.source_level &&
        entry.output_level == reservation.output_level) {
      return true;
    }
  }
  return false;
}

void NoFDBCompactionReservationTable::Release(
    NoFDBCompactionReservation* reservation) {
  if (reservation == nullptr || !reservation->active) {
    return;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  active_.erase(
      std::remove_if(active_.begin(), active_.end(),
                     [&](const Entry& entry) {
                       return entry.reservation_id ==
                              reservation->reservation_id;
                     }),
      active_.end());
  reservation->Reset();
}

void NoFDBCompactionReservationTable::Clear() {
  std::lock_guard<std::mutex> lock(mutex_);
  active_.clear();
}

uint32_t NoFDBCompactionReservationTable::ActiveReservationCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return static_cast<uint32_t>(active_.size());
}

bool NoFDBCompactionReservationTable::ExactInputConflict(
    const Entry& entry, const NoFDBCompactionPlan& plan) {
  for (SSMetaData* reserved : entry.inputs) {
    if (reserved == nullptr) {
      continue;
    }
    for (uint8_t input_index = 0; input_index < 2; ++input_index) {
      for (SSMetaData* candidate : plan.inputs(input_index)) {
        if (candidate == nullptr) {
          continue;
        }
        if (reserved == candidate ||
            (reserved->version_no != 0 &&
             reserved->version_no == candidate->version_no)) {
          return true;
        }
      }
    }
  }
  return false;
}

bool NoFDBCompactionReservationTable::LevelRangesMayConflict(
    const Entry& entry, const NoFDBCompactionPlan& plan) {
  return entry.source_level == plan.source_level() ||
         entry.source_level == plan.output_level() ||
         entry.output_level == plan.source_level() ||
         entry.output_level == plan.output_level();
}

bool NoFDBCompactionReservationTable::RangeOverlaps(
    const Entry& entry, const NoFDBCompactionPlan& plan,
    const Comparator* user_comparator) {
  return user_comparator->Compare(entry.smallest.user_key(),
                                  plan.largest().user_key()) <= 0 &&
         user_comparator->Compare(plan.smallest().user_key(),
                                  entry.largest.user_key()) <= 0;
}

}  // namespace ROCKSDB_NAMESPACE
