#ifndef NOFDB_WAL_MANAGER_IPP
#define NOFDB_WAL_MANAGER_IPP

#include <iomanip>
#include <iostream>

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_committer.h"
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
      _buffers(nullptr),
      _whoami(whoami),
      _rdma_block(nullptr),
      _is_degraded_service(is_degraded_service),
      _whoami_of_current_process(whoami_of_current_process),
      _client_write_bytes(0),
      _wal_write_bytes(0){
  assert((max_lba - min_lba) % N == 0);
  assert(NoFDBConfig::wal_block_size % info.lba_size == 0);
  uint64_t wal_buffer_size_alligned = ((wal_buffer_size + NoFDBConfig::wal_block_size - 1) / NoFDBConfig::wal_block_size) * NoFDBConfig::wal_block_size;
  NOFDB_LOG_INFO("NoFDBWALManager: buffer_size %lu\n", wal_buffer_size_alligned);
  if(NoFDBConfig::wal_allow_buffering){
    _buffers = (NOFLOG::NOFLogBuffer*)new NOFLOG::NOFLogBuffer(MMAP_WALK, info.lba_size);
    if(this->_is_degraded_service){
      uint64_t walk_index = ((this->_whoami_of_current_process > this->_whoami) ? (this->_whoami_of_current_process - this->_whoami) : (this->_whoami_of_current_process + NoFDBConfig::node_num - this->_whoami)) - 1;
      void* buffer = nullptr;
      this->_buffers->GetBuffer(&buffer);
      memcpy(buffer, (void*)(MMAP_ADDR_BEGIN + walk_index * MMAP_WALK), MMAP_WALK);
    }
    void* buffer = nullptr;
    this->_buffers->GetBuffer(&buffer);
    _rdma_block = new NOFRdmaControlBlock(NoFDBConfig::server_addrs, this->_whoami, (uint64_t)buffer, MMAP_WALK, this->_is_degraded_service, thread_num);
    _rdma_block->OpenRdmaControlBlock();
  }
  uint64_t wal_range = (max_lba - min_lba) / N;
  
  uint64_t wal_walker = min_lba;

  for (size_t i = 0; i < N; ++i) {
    NoFDBWAL* newwal = new NoFDBWAL(info, wal_walker, wal_walker + wal_range,
                     NoFDBConfig::wal_allow_buffering, nof_client, thread_num, version, _buffers, i, wal_buffer_size_alligned, this->_rdma_block);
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
  if (this->_rdma_block != nullptr) {
    this->_rdma_block->CloseRdmaControlBlock();
  }
  delete lock;
  delete _buffers;
}

template <std::size_t N>
bool NoFDBWALManager<N>::WALAvailable() {
  NOFDB_LOG_INFO("WALAvailable: wal_head: %lu, wal_tail: %lu\n", wal_head_, wal_tail_);
  if (wal_head_ == wal_tail_) {
    return false;
  } else if (wal_head_ > wal_tail_) {
    return (wal_head_ - wal_tail_) < (N - 1);
  } else {
    return (wal_tail_ - wal_head_) > 1;
  }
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
  current_wal_ = wals_[wal_head_];
  if (!current_wal_->Empty()) {
    assert(false);
    NOFDB_LOG_ERROR("ERROR: WAL: New WAL is not empty\n");
  }
  wals_[wal_head_]->Reset();
  wal_head_++;
  if (wal_head_ == N) {
    wal_head_ = 0;
  }
  *wal = current_wal_;
  current_wal_->Ref();
  current_wal_->MarkActiveAndSetVersion(version);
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
  if (!next_wal->Empty()) {
    lock->unlock();
    return Status::Busy("NoFDB next WAL segment is not empty");
  }
  Status status = next_wal->Reset();
  if (!status.ok()) {
    lock->unlock();
    return status;
  }
  wal_head_++;
  if (wal_head_ == N) {
    wal_head_ = 0;
  }

  next_wal->MarkActiveAndSetVersion(version);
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
  if ((wal_head_ == 0 && wal_tail_ == N - 1) ||
      (wal_head_ != 0 && wal_head_ - 1 == wal_tail_)) {
    wals_[wal_head_]->Reset();
    current_wal_ = wals_[wal_head_];
    if (!current_wal_->Empty()) {
      assert(false);
      NOFDB_LOG_ERROR("ERROR: WAL: New WAL is not empty\n");
    }
    wal_head_++;
    if (wal_head_ == N) {
      wal_head_ = 0;
    }
  } else {
    current_wal_ = wals_[wal_head_ == 0 ? N - 1 : wal_head_ - 1];
  }
  current_wal_->MarkActiveAndSetVersion(version);
  current_wal_->Ref();
  lock->unlock();
  return current_wal_;
}

template <std::size_t N>
Status NoFDBWALManager<N>::ResetOldWALs() {
  NOFDB_LOG_INFO("ResetOldWALs start: wal_head %lu, wal_tail %lu\n", wal_head_, wal_tail_);
  lock->lock();
  size_t start = wal_tail_;
  size_t end = (wal_head_ == 0) ? N - 1 : wal_head_ - 1;
  while (start != end) {
    if (wals_[wal_tail_]->Getref() > 1) {
      lock->unlock();
      NOFDB_LOG_INFO("ResetOldWALs end: wal_head %lu, wal_tail %lu\n", wal_head_, wal_tail_);
      return Status::OK();
    }
    wals_[wal_tail_]->Reset();
    wal_tail_++;
    if (wal_tail_ == N) {
      wal_tail_ = 0;
    }
    start = (start + 1) % N;
  }
  lock->unlock();
  NOFDB_LOG_INFO("ResetOldWALs end: wal_head %lu, wal_tail %lu\n", wal_head_, wal_tail_);
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::ResetAllForFreshOpen() {
  NOFDB_LOG_INFO("ResetAllForFreshOpen start\n");
  lock->lock();
  Status status;
  for (size_t i = 0; i < N; ++i) {
    status = wals_[i]->Reset();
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
  lock->unlock();
  NOFDB_LOG_INFO("ResetAllForFreshOpen end\n");
  return Status::OK();
}

template <std::size_t N>
Status NoFDBWALManager<N>::Recover(NoFDBMemtable* mem, SequenceNumber* seq) {
  Status s = Status::OK();
  // Recover WAL pointers
  for (auto i = wals_.begin(); i != wals_.end(); i++) {
    s = (*i)->Recover(this->_is_degraded_service);
    if (!s.ok()) return s;
  }
  // Find head and tail of manager
  bool first_non_empty = false;
  bool first_empty_after_non_empty = false;
  wal_head_ = 0;
  wal_tail_ = N - 1;
  for (size_t i = 0; i < wals_.size(); i++) {
    if (!wals_[i]->Empty() && !first_non_empty) {
      // potential tail or head
      first_non_empty = true;
      wal_head_ = i + 1;
      if (i > 0) {
        wal_tail_ = i;
      }
    } else if (!wals_[i]->Empty() && first_empty_after_non_empty) {
      // a gap in the middle?
      wal_tail_ = i;
      break;
    } else if (!wals_[i]->Empty() && first_non_empty) {
      // the head is moving one further
      wal_head_ = i + 1;
    } else if (wals_[i]->Empty() && !first_empty_after_non_empty &&
               first_non_empty) {
      // head can not move further
      first_empty_after_non_empty = true;
    }
  }
  if (wal_head_ >= N) {
    wal_head_ = 0;
  }
  NOFDB_LOG_INFO("Recover: wal_head %lu, wal_tail %lu\n", wal_head_, wal_tail_);
  size_t current = wal_tail_;
  while (current != wal_head_) {
    s = wals_[current]->Replay(mem, seq);
    current = (current + 1) % N;
  }
  s = wals_[wal_head_]->Replay(mem, seq);
  return s;
}

template <std::size_t N>
std::vector<std::pair<std::string, const TimingCounter>>
NoFDBWALManager<N>::GetAdditionalWALStatistics() {
  TimingCounter prepare_append_perf_counter_;
  TimingCounter total_append_perf_counter;
  TimingCounter submit_async_append_perf_counter_;
  TimingCounter submit_sync_append_perf_counter_;
  TimingCounter submit_buffered_append_perf_counter_;  
  TimingCounter sync_perf_counter_;
  TimingCounter replay_perf_counter;
  TimingCounter recovery_perf_counter;
  TimingCounter reset_perf_counter;

  // Merge the perf counters (this is safe)
  for (size_t i = 0; i < N; i++) {
    prepare_append_perf_counter_ += wals_[i]->GetPrepareAppendPerfCounter();
    total_append_perf_counter += wals_[i]->GetTotalAppendPerfCounter();
    submit_async_append_perf_counter_ += wals_[i]->GetSubmitAsyncAppendPerfCounter();
    submit_sync_append_perf_counter_ += wals_[i]->GetSubmitSyncAppendPerfCounter();
    submit_buffered_append_perf_counter_ += wals_[i]->GetBufferedAppendPerfCounter();
    sync_perf_counter_ += wals_[i]->GetSyncPerfCounter();
    replay_perf_counter += wals_[i]->GetReplayPerfCounter();
    recovery_perf_counter += wals_[i]->GetRecoveryPerfCounter();
    reset_perf_counter += wals_[i]->GetResetPerfCounter();
  }

  return {{"WAL Appends (tot)", total_append_perf_counter},
          {"WAL Appends (prep)", prepare_append_perf_counter_},
          {"WAL Appends (sub)", submit_async_append_perf_counter_},
          {"WAL Appends (sync)", submit_sync_append_perf_counter_},
          {"WAL Appends (buf)", submit_buffered_append_perf_counter_},
          {"Syncs", sync_perf_counter_},
          {"Replays", replay_perf_counter},
          {"Resets", reset_perf_counter},
          {"Recovery", recovery_perf_counter}};
}

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WAL_MANAGER_IPP
