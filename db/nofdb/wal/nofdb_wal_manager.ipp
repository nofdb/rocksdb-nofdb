#ifndef NOFDB_WAL_MANAGER_IPP
#define NOFDB_WAL_MANAGER_IPP

#include <iomanip>
#include <iostream>
#include <utility>

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/write_batch_internal.h"
#include "port/port.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/write_batch.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
template <std::size_t N>
NoFDBWALManager<N>::NoFDBWALManager(const NOFLOG::DeviceInfo& info,
                                    const uint64_t min_lba,
                                    const uint64_t max_lba,
                                    NoFClient* nof_client, uint64_t thread_num, uint8_t whoami, uint32_t version, uint64_t wal_buffer_size,
                                    uint64_t is_degraded_service, uint64_t whoami_of_current_process)
    : wal_head_(0),
      wal_tail_(N - 1),
      current_wal_(nullptr),
      reset_in_progress_(nullptr),
      _whoami(whoami),
      _is_degraded_service(is_degraded_service),
      _whoami_of_current_process(whoami_of_current_process),
      _client_write_bytes(0),
      _wal_write_bytes(0),
      next_generation_(std::max<uint64_t>(1, static_cast<uint64_t>(version) + 1)){
  assert((max_lba - min_lba) % N == 0);
  assert(NoFDBConfig::wal_block_size % info.lba_size == 0);
  uint64_t wal_buffer_size_alligned = ((wal_buffer_size + NoFDBConfig::wal_block_size - 1) / NoFDBConfig::wal_block_size) * NoFDBConfig::wal_block_size;
  NOFDB_LOG_INFO("NoFDBWALManager: buffer_size %lu\n", wal_buffer_size_alligned);
  uint64_t wal_range = (max_lba - min_lba) / N;
  
  uint64_t wal_walker = min_lba;

  for (size_t i = 0; i < N; ++i) {
    NoFDBWAL* newwal = new NoFDBWAL(info, wal_walker, wal_walker + wal_range,
                     nof_client, thread_num, version, i,
                     wal_buffer_size_alligned);
    newwal->Ref();
    wals_[i] = newwal;
    wal_walker += wal_range;
  }
  lock = new SpinLock;
}

template <std::size_t N>
NoFDBWALManager<N>::~NoFDBWALManager() {
  // for (auto i = wals_.begin(); i != wals_.end(); ++i) {
  //   if ((*i) != nullptr) {
  //     (*i)->Sync();
  //     (*i)->Unref();
  //   }
  // }
  delete lock;
}

template <std::size_t N>
bool NoFDBWALManager<N>::WALAvailable() {
  NOFDB_LOG_INFO("WALAvailable: wal_head: %lu, wal_tail: %lu\n", wal_head_, wal_tail_);
  // wal_head_ is the next candidate segment to publish. wal_tail_ is the
  // guarded segment advanced by the reclaim pipeline. A new WAL can be
  // published whenever the next candidate is not the guard. The old distance
  // check incorrectly rejected states such as head=1, tail=2 for a 3-segment
  // ring, leaving a foreground owner unable to seal/rotate after recovery.
  return wal_head_ != wal_tail_;
}

template <std::size_t N>
Status NoFDBWALManager<N>::NewWAL(NoFDBWAL* before_wal, NoFDBWAL** wal, uint64_t thread_id, uint64_t version) {
  lock->lock();
  if(NoFDBConfig::calculate_write_amplification){
    this->AddClientBytes(before_wal->GetClientBytes());
    this->AddWalWriteBytes(before_wal->GetWalWriteBytes());
  }
  if(before_wal != current_wal_){
    before_wal->Close(thread_id);
    before_wal->Unref();
    if(before_wal->Getref() <= 1){
      before_wal->MarkInactive();
    }
    *wal = current_wal_;
    current_wal_->Ref();
    lock->unlock();
    return Status::OK();
  }
  if (!WALAvailable()) {
    lock->unlock();
    return Status::Busy();
  }
  if (current_wal_ != nullptr) {
    current_wal_->Close(thread_id);
    current_wal_->Unref();
    if(before_wal->Getref() <= 1){
      before_wal->MarkInactive();
    }
  }
  const size_t previous_head = wal_head_;
  current_wal_ = wals_[wal_head_];
  wal_head_++;
  if (wal_head_ == N) {
    wal_head_ = 0;
  }
  *wal = current_wal_;
  current_wal_->Ref();
  Status active_status = current_wal_->MarkActiveAndSetGeneration(version);
  if (!active_status.ok()) {
    current_wal_->Unref();
    current_wal_ = nullptr;
    wal_head_ = previous_head;
    lock->unlock();
    return active_status;
  }
  next_generation_ = std::max<uint64_t>(next_generation_, version + 1);
  lock->unlock();
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::NewThreadWAL(NoFDBWAL* before_wal, NoFDBWAL** wal,
                                        uint64_t thread_id,
                                        uint64_t version) {
  if (wal == nullptr) {
    return Status::InvalidArgument("invalid WAL output pointer");
  }
  lock->lock();
  if (!WALAvailable()) {
    lock->unlock();
    return Status::Busy("NoFDB WAL ring has no free segment");
  }

  if (before_wal != nullptr) {
    if (NoFDBConfig::calculate_write_amplification) {
      this->AddClientBytes(before_wal->GetClientBytes());
      this->AddWalWriteBytes(before_wal->GetWalWriteBytes());
    }
    Status close_status = before_wal->Close(thread_id);
    if (!close_status.ok()) {
      lock->unlock();
      return close_status;
    }
  }

  NoFDBWAL* next_wal = wals_[wal_head_];
  if (next_wal->Getref() > 1) {
    lock->unlock();
    return Status::Busy("NoFDB next WAL segment is still referenced");
  }
  wal_head_++;
  if (wal_head_ == N) {
    wal_head_ = 0;
  }

  Status active_status = next_wal->MarkActiveAndSetGeneration(version);
  if (!active_status.ok()) {
    wal_head_ = wal_head_ == 0 ? N - 1 : wal_head_ - 1;
    lock->unlock();
    return active_status;
  }
  next_generation_ = std::max<uint64_t>(next_generation_, version + 1);
  next_wal->Ref();
  *wal = next_wal;
  current_wal_ = next_wal;

  if (before_wal != nullptr) {
    const size_t refs_before_unref = before_wal->Getref();
    before_wal->Unref();
    if (refs_before_unref == 2) {
      before_wal->MarkInactive();
    }
  }
  lock->unlock();
  return Status::OK();
}

template <std::size_t N>
NoFDBWAL* NoFDBWALManager<N>::GetCurrentWAL(uint64_t version) {
  lock->lock();
  if (current_wal_ != nullptr) {
    current_wal_->Ref();
    lock->unlock();
    return current_wal_;
  }
  const size_t previous_head = wal_head_;
  bool advanced_head = false;
  if ((wal_head_ == 0 && wal_tail_ == N - 1) ||
      (wal_head_ != 0 && wal_head_ - 1 == wal_tail_)) {
    current_wal_ = wals_[wal_head_];
    wal_head_++;
    if (wal_head_ == N) {
      wal_head_ = 0;
    }
    advanced_head = true;
  } else {
    current_wal_ = wals_[wal_head_ == 0 ? N - 1 : wal_head_ - 1];
  }
  Status active_status = current_wal_->MarkActiveAndSetGeneration(version);
  if (!active_status.ok()) {
    current_wal_ = nullptr;
    if (advanced_head) {
      wal_head_ = previous_head;
    }
    lock->unlock();
    return nullptr;
  }
  next_generation_ = std::max<uint64_t>(next_generation_, version + 1);
  current_wal_->Ref();
  lock->unlock();
  return current_wal_;
}

template <std::size_t N>
Status NoFDBWALManager<N>::TryStartWALReclaim(NoFDBWAL** wal) {
  if (wal == nullptr) {
    return Status::InvalidArgument("invalid WAL reset candidate output");
  }
  *wal = nullptr;

  lock->lock();
  if (reset_in_progress_ != nullptr) {
    lock->unlock();
    return Status::Busy("NoFDB WAL reset already in progress");
  }

  size_t start = wal_tail_;
  const size_t end = (wal_head_ == 0) ? N - 1 : wal_head_ - 1;
  if (start == end) {
    lock->unlock();
    return Status::OK();
  }

  NoFDBWAL* candidate = wals_[wal_tail_];
  if (candidate == nullptr || candidate->Getref() > 1) {
    lock->unlock();
    return Status::OK();
  }

  candidate->Ref();
  reset_in_progress_ = candidate;
  *wal = candidate;
  lock->unlock();
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::CompleteWALReclaim(NoFDBWAL* wal) {
  if (wal == nullptr) {
    return Status::InvalidArgument("invalid WAL reset completion target");
  }

  lock->lock();
  if (reset_in_progress_ != wal || wals_[wal_tail_] != wal) {
    lock->unlock();
    return Status::Corruption("NoFDB WAL reset completion order mismatch");
  }

  wal_tail_++;
  if (wal_tail_ == N) {
    wal_tail_ = 0;
  }
  reset_in_progress_ = nullptr;
  wal->Unref();
  lock->unlock();
  return Status::OK();
}

template <std::size_t N>
void NoFDBWALManager<N>::AbortWALReclaim(NoFDBWAL* wal) {
  if (wal == nullptr) {
    return;
  }

  lock->lock();
  if (reset_in_progress_ == wal) {
    reset_in_progress_ = nullptr;
    wal->Unref();
  }
  lock->unlock();
}

template <std::size_t N>
Status NoFDBWALManager<N>::ResetAllForFreshOpenDestructive() {
  NOFDB_LOG_INFO("ResetAllForFreshOpen start\n");
  lock->lock();
  Status status;
  for (size_t i = 0; i < N; ++i) {
    status = wals_[i]->ResetForFreshOpenDestructive(
        NoFDBConfig::background_wal_reset_window_bytes);
    if (!status.ok()) {
      lock->unlock();
      return status;
    }
  }
  wal_head_ = 0;
  wal_tail_ = N - 1;
  current_wal_ = nullptr;
  _client_write_bytes = 0;
  _wal_write_bytes = 0;
  next_generation_ = 1;
  lock->unlock();
  NOFDB_LOG_INFO("ResetAllForFreshOpen end\n");
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::ExportOwnerWALState(
    uint32_t owner_id, NoFDBOwnerWALStateEntry* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner WAL state output");
  }
  lock->lock();
  NoFDBOwnerWALStateEntry out;
  out.owner_id = owner_id;
  NoFDBWAL* active = current_wal_;
  if (active == nullptr) {
    const size_t segment = wal_head_ < N ? wal_head_ : 0;
    out.active_segment_id = static_cast<uint32_t>(segment);
    out.active_generation =
        next_generation_ == 0 ? 0 : std::max<uint64_t>(1, next_generation_ - 1);
    out.append_lba_offset = 0;
    out.next_record_index = 1;
  } else {
    out.active_segment_id = static_cast<uint32_t>(active->wal_id());
    out.active_generation = active->generation();
    out.append_lba_offset = active->append_lba_offset();
    out.next_record_index = active->next_record_index();
  }
  out.replay_start_segment_id = out.active_segment_id;
  out.replay_start_generation = out.active_generation;
  out.reclaim_segment_id =
      out.active_segment_id == 0 ? static_cast<uint32_t>(N - 1)
                                 : out.active_segment_id - 1;
  out.reclaim_generation =
      out.active_generation == 0 ? 0 : out.active_generation - 1;
  *state = std::move(out);
  lock->unlock();
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::RecoverFromMetadataState(
    const NoFDBOwnerWALStateEntry& state, NoFDBMemtable* mem,
    SequenceNumber* seq) {
  if (mem == nullptr || seq == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL metadata recovery input");
  }
  if (state.active_segment_id >= N || state.replay_start_segment_id >= N ||
      state.reclaim_segment_id >= N) {
    return Status::Corruption("NoFDB WAL metadata segment id out of range");
  }
  if (state.active_generation < state.replay_start_generation) {
    return Status::Corruption("NoFDB WAL metadata generation range invalid");
  }

  lock->lock();
  current_wal_ = wals_[state.active_segment_id];
  wal_head_ = (state.active_segment_id + 1) % N;
  wal_tail_ = state.reclaim_segment_id;
  next_generation_ = state.active_generation + 1;
  lock->unlock();

  Status s = Status::OK();
  uint32_t segment = state.replay_start_segment_id;
  uint64_t generation = state.replay_start_generation;
  while (generation <= state.active_generation) {
    NoFDBWAL* wal = wals_[segment];
    s = wal->RecoverGeneration(generation);
    if (!s.ok()) {
      return s;
    }
    s = wal->Replay(mem, seq);
    if (!s.ok()) {
      return s;
    }
    if (generation == state.active_generation) {
      break;
    }
    segment = (segment + 1) % N;
    generation++;
  }
  return Status::OK();
}

template <std::size_t N>
std::vector<std::pair<std::string, const TimingCounter>>
NoFDBWALManager<N>::GetAdditionalWALStatistics() {
  TimingCounter replay_perf_counter;
  TimingCounter recovery_perf_counter;
  TimingCounter reset_perf_counter;

  // Merge the perf counters (this is safe)
  for (size_t i = 0; i < N; i++) {
    replay_perf_counter += wals_[i]->GetReplayPerfCounter();
    recovery_perf_counter += wals_[i]->GetRecoveryPerfCounter();
    reset_perf_counter += wals_[i]->GetResetPerfCounter();
  }

  return {{"Replays", replay_perf_counter},
          {"Resets", reset_perf_counter},
          {"Recovery", recovery_perf_counter}};
}

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WAL_MANAGER_IPP
