#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <utility>

namespace ROCKSDB_NAMESPACE {

void NoFDBImpl::PublishForegroundWAL(uint8_t parallel_number,
                                     uint64_t thread_id, NoFDBWAL* wal) {
  wal_[parallel_number][thread_id] = wal;
  foreground_wal_[parallel_number][thread_id].store(
      wal, std::memory_order_release);
}

void NoFDBImpl::PublishActiveForegroundEpoch(uint8_t parallel_number) {
  active_foreground_epoch_[parallel_number].store(
      active_foreground_epoch_owner_[parallel_number].get(),
      std::memory_order_release);
}

void NoFDBImpl::CaptureWALRefForMemEpoch(uint8_t parallel_number,
                                         NoFDBWAL* wal) {
  if (wal == nullptr) {
    return;
  }
  std::vector<NoFDBWAL*>& refs = active_mem_wal_refs_[parallel_number];
  if (std::find(refs.begin(), refs.end(), wal) != refs.end()) {
    return;
  }
  wal->Ref();
  refs.push_back(wal);
}

Status NoFDBImpl::PrepareDirectForegroundPut(
    uint64_t aligned_wal_size, uint64_t thread_id, uint8_t parallel_number,
    DirectForegroundWriteContext* ctx) {
  if (ctx == nullptr) {
    return Status::InvalidArgument("invalid direct foreground context");
  }
  if (!bg_error_.ok()) {
    return bg_error_;
  }

  for (uint32_t attempt = 0; attempt < 4; ++attempt) {
    NoFDBForegroundEpoch* epoch =
        active_foreground_epoch_[parallel_number].load(
            std::memory_order_acquire);
    if (epoch == nullptr) {
      return Status::InvalidArgument("NoFDB active foreground epoch is null");
    }
    NoFDBWAL* wal = foreground_wal_[parallel_number][thread_id].load(
        std::memory_order_acquire);
    if (wal == nullptr) {
      return Status::InvalidArgument("NoFDB active foreground WAL is null");
    }
    if (!epoch->TryEnter()) {
      port::AsmVolatilePause();
      continue;
    }

    NoFDBForegroundEpochGuard guard(epoch);
    NoFDBMemtable* memtable = epoch->memtable();
    if (memtable == nullptr) {
      return Status::InvalidArgument("NoFDB active foreground memtable is null");
    }
    if (memtable->ShouldScheduleFlush()) {
      guard.Reset();
      return SlowPrepareDirectForegroundPut(aligned_wal_size, thread_id,
                                            parallel_number, ctx);
    }

    ctx->epoch_guard = std::move(guard);
    ctx->memtable = memtable;
    ctx->wal = wal;
    ctx->stripe = parallel_number;
    return Status::OK();
  }

  return SlowPrepareDirectForegroundPut(aligned_wal_size, thread_id,
                                        parallel_number, ctx);
}

Status NoFDBImpl::SlowPrepareDirectForegroundPut(
    uint64_t aligned_wal_size, uint64_t thread_id, uint8_t parallel_number,
    DirectForegroundWriteContext* ctx) {
  std::unique_lock<std::mutex> stripe_guard(
      foreground_slow_mu_[parallel_number]);

  Status status;
  mutex_.Lock();
  if (!bg_error_.ok()) {
    status = bg_error_;
    mutex_.Unlock();
    return status;
  }

  NoFDBMemtable* active_mem = mem_[parallel_number];
  NoFDBWAL* active_wal = foreground_wal_[parallel_number][thread_id].load(
      std::memory_order_acquire);
  const bool mem_has_room =
      active_mem != nullptr && !active_mem->ShouldScheduleFlush();
  const bool wal_has_room =
      active_wal != nullptr &&
      active_wal->SpaceLeftDirectAligned(aligned_wal_size);

  if (!mem_has_room ||
      (!wal_has_room &&
       active_mem_wal_epoch_count_[parallel_number] >=
           NoFDBConfig::foreground_max_wal_epochs_per_memtable)) {
    if (!wal_man_[parallel_number]->WALAvailable()) {
      status = wal_man_[parallel_number]->ResetOldWALs();
      if (!status.ok()) {
        MaybeScheduleFlush(parallel_number);
        mutex_.Unlock();
        return status;
      }
    }
    _lock_imm_and_version_ref->lock();
    status = SealActiveMemtableForDirectWrite(parallel_number, thread_id);
    _lock_imm_and_version_ref->unlock();
    if (status.ok()) {
      MaybeScheduleFlush(parallel_number);
      MaybeScheduleCompactionL0();
    } else {
      MaybeScheduleFlush(parallel_number);
    }
  } else if (!wal_has_room) {
    status = RotateDirectWALForThread(parallel_number, thread_id);
    if (status.IsBusy()) {
      Status reset_status = wal_man_[parallel_number]->ResetOldWALs();
      if (reset_status.ok()) {
        status = RotateDirectWALForThread(parallel_number, thread_id);
      } else {
        status = reset_status;
      }
    }
    if (!status.ok()) {
      MaybeScheduleFlush(parallel_number);
    }
  } else {
    status = Status::OK();
  }
  mutex_.Unlock();

  if (!status.ok()) {
    return status.IsBusy()
               ? Status::Busy("NoFDB direct foreground resources busy")
               : status;
  }
  stripe_guard.unlock();
  return PrepareDirectForegroundPut(aligned_wal_size, thread_id,
                                    parallel_number, ctx);
}

}  // namespace ROCKSDB_NAMESPACE
