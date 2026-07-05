#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <atomic>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <utility>

#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool NoFDBEval11ForegroundTraceEnabled() {
  static const bool enabled = []() {
    const char* raw = std::getenv("NOFDB_EVAL11_TRACE_FOREGROUND");
    return raw != nullptr && raw[0] != '\0' && std::strcmp(raw, "0") != 0 &&
           std::strcmp(raw, "false") != 0 &&
           std::strcmp(raw, "FALSE") != 0;
  }();
  return enabled;
}

void NoFDBEval11ForegroundTrace(const char* format, ...) {
  if (!NoFDBEval11ForegroundTraceEnabled()) {
    return;
  }
  std::fprintf(stderr, "[nofdb-eval11-foreground] ");
  va_list ap;
  va_start(ap, format);
  std::vfprintf(stderr, format, ap);
  va_end(ap);
  std::fflush(stderr);
}

bool NoFDBEval11TraceRepeated(std::atomic<uint64_t>* counter) {
  if (counter == nullptr || !NoFDBEval11ForegroundTraceEnabled()) {
    return false;
  }
  const uint64_t value = counter->fetch_add(1, std::memory_order_relaxed) + 1;
  return value <= 16 || (value & (value - 1)) == 0 ||
         value % 65536 == 0;
}

}  // namespace

NoFDBForegroundOwnerState* NoFDBImpl::GetForegroundOwner(uint32_t owner_id) {
  if (owner_id >= foreground_owners_.size()) {
    return nullptr;
  }
  return foreground_owners_[owner_id].get();
}

const NoFDBForegroundOwnerState* NoFDBImpl::GetForegroundOwner(
    uint32_t owner_id) const {
  if (owner_id >= foreground_owners_.size()) {
    return nullptr;
  }
  return foreground_owners_[owner_id].get();
}

bool NoFDBImpl::HasSealedMemtableEpochs(uint32_t owner_id) const {
  const NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  return owner != nullptr && !owner->sealed_epochs.empty();
}

Status NoFDBImpl::CaptureOwnerWALRefForMemEpoch(
    NoFDBForegroundOwnerState* owner, NoFDBWAL* wal) {
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground owner");
  }
  return owner->active.protected_wals.Add(wal);
}

Status NoFDBImpl::BuildOwnerWALStateSnapshot(
    NoFDBWALRecoveredState* state) const {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL state snapshot output");
  }
  NoFDBWALRecoveredState snapshot;
  snapshot.owner_state_epoch =
      manifest_ == nullptr ? 0 : manifest_->metadata_epoch() + 1;
  snapshot.owners.reserve(foreground_owners_.size());
  for (const auto& owner_holder : foreground_owners_) {
    NoFDBForegroundOwnerState* owner = owner_holder.get();
    if (owner == nullptr || owner->wal_manager == nullptr) {
      continue;
    }
    NoFDBOwnerWALStateEntry entry;
    Status s = owner->wal_manager->ExportOwnerWALState(owner->owner_id,
                                                       &entry);
    if (!s.ok()) {
      return s;
    }
    const uint64_t active_generation =
        owner->next_wal_epoch_id == 0 ? entry.active_generation
                                      : owner->next_wal_epoch_id - 1;
    const uint64_t active_count =
        std::max<uint64_t>(1, owner->active.wal_epoch_count);
    entry.active_generation = active_generation;
    entry.replay_start_generation =
        active_generation + 1 > active_count
            ? active_generation + 1 - active_count
            : 1;
    const uint32_t distance =
        static_cast<uint32_t>(active_generation -
                              entry.replay_start_generation);
    entry.replay_start_segment_id =
        (entry.active_segment_id + NoFDBConfig::wal_count -
         (distance % NoFDBConfig::wal_count)) %
        NoFDBConfig::wal_count;
    entry.reclaim_segment_id =
        entry.replay_start_segment_id == 0
            ? static_cast<uint32_t>(NoFDBConfig::wal_count - 1)
            : entry.replay_start_segment_id - 1;
    entry.reclaim_generation =
        entry.replay_start_generation == 0
            ? 0
            : entry.replay_start_generation - 1;
    snapshot.owners.push_back(std::move(entry));
  }
  *state = std::move(snapshot);
  return Status::OK();
}

Status NoFDBImpl::CaptureOwnerWALStateForMetadata(
    NoFDBVersionEdit* edit) {
  if (edit == nullptr) {
    return Status::InvalidArgument("invalid NoFDB metadata WAL state edit");
  }
  NoFDBWALRecoveredState snapshot;
  Status s = BuildOwnerWALStateSnapshot(&snapshot);
  if (!s.ok()) {
    return s;
  }
  edit->SetOwnerWALState(snapshot);
  return Status::OK();
}

void NoFDBImpl::PublishOwnerForegroundWAL(NoFDBForegroundOwnerState* owner,
                                          NoFDBWAL* wal) {
  if (owner == nullptr) {
    return;
  }
  owner->active_wal = wal;
  owner->published_wal.store(wal, std::memory_order_release);
}

void NoFDBImpl::PublishOwnerForegroundEpoch(
    NoFDBForegroundOwnerState* owner) {
  if (owner == nullptr) {
    return;
  }
  owner->active.published_epoch.store(owner->active.epoch_owner.get(),
                                      std::memory_order_release);
}

Status NoFDBImpl::ResolveTrustedForegroundOwner(
    uint64_t owner_thread_id, NoFDBForegroundRoute* route) const {
  return NoFDBResolveTrustedForegroundOwner(owner_thread_id,
                                            foreground_owner_count_, route);
}

Status NoFDBImpl::ResolveSingleOwnerCompatibilityRoute(
    const char* operation, uint64_t* owner_thread_id) const {
  if (owner_thread_id == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner route output");
  }
  if (foreground_owner_count_ == 1) {
    *owner_thread_id = 0;
    return Status::OK();
  }
  if (foreground_owner_count_ == 0) {
    return Status::InvalidArgument("NoFDB foreground owner count is zero");
  }
  return Status::NotSupported(
      std::string("NoFDB generic ") +
      (operation == nullptr ? "operation" : operation) +
      " requires explicit owner routing when foreground owner count is greater "
      "than one; use the owner-routed Put/Delete/Get API");
}

uint64_t NoFDBImpl::AllocateOwnerWriteSequence(
    NoFDBForegroundOwnerState* owner, uint64_t count) {
  assert(owner != nullptr);
  assert(count > 0);
  if (owner->next_sequence == 0 ||
      owner->next_sequence + count - 1 > owner->sequence_limit) {
    const uint64_t block_size =
        std::max<uint64_t>(NoFDBConfig::foreground_sequence_block_size, count);
    const uint64_t first = versions_->AllocateSequenceBlock(block_size);
    owner->next_sequence = first;
    owner->sequence_limit = first + block_size - 1;
  }
  const uint64_t first = owner->next_sequence;
  owner->next_sequence += count;
  return first;
}

Status NoFDBImpl::PrepareForegroundWriteTarget(
    uint64_t aligned_wal_size, uint64_t thread_id, uint32_t owner_id,
  ForegroundWriteContext* ctx) {
  if (ctx == nullptr) {
    return Status::InvalidArgument("invalid foreground write context");
  }
  Status background_status = CurrentBackgroundError();
  if (!background_status.ok()) {
    return background_status;
  }
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground owner");
  }
  if (thread_id != owner_id) {
    return Status::InvalidArgument(
        "NoFDB foreground lifecycle must run on the owner thread");
  }

  for (uint32_t attempt = 0; attempt < 4; ++attempt) {
    NoFDBForegroundEpoch* epoch =
        owner->active.published_epoch.load(std::memory_order_acquire);
    NoFDBWAL* wal = owner->published_wal.load(std::memory_order_acquire);
    if (epoch == nullptr || wal == nullptr) {
      return Status::InvalidArgument("NoFDB owner foreground state is null");
    }
    if (!epoch->TryEnter()) {
      port::AsmVolatilePause();
      continue;
    }

    NoFDBForegroundEpochGuard guard(epoch);
    NoFDBMemtable* memtable = epoch->memtable();
    if (memtable == nullptr) {
      return Status::InvalidArgument("NoFDB active owner MemTable is null");
    }
    if (memtable->ShouldScheduleFlush() ||
        !wal->SpaceLeftForegroundAligned(aligned_wal_size)) {
      guard.Reset();
      return SlowPrepareForegroundWriteTarget(aligned_wal_size, thread_id,
                                            owner_id, ctx);
    }

    ctx->epoch_guard = std::move(guard);
    ctx->memtable = memtable;
    ctx->wal = wal;
    ctx->owner_id = owner_id;
    return Status::OK();
  }

  return SlowPrepareForegroundWriteTarget(aligned_wal_size, thread_id, owner_id,
                                        ctx);
}

Status NoFDBImpl::SlowPrepareForegroundWriteTarget(
    uint64_t aligned_wal_size, uint64_t thread_id, uint32_t owner_id,
    ForegroundWriteContext* ctx) {
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground owner");
  }

  Status status;
  Status background_status = CurrentBackgroundError();
  if (!background_status.ok()) {
    return background_status;
  }

  NoFDBMemtable* active_mem = owner->active.memtable;
  NoFDBWAL* active_wal =
      owner->published_wal.load(std::memory_order_acquire);
  const bool mem_has_room =
      active_mem != nullptr && !active_mem->ShouldScheduleFlush();
  const bool wal_has_room =
      active_wal != nullptr &&
      active_wal->SpaceLeftForegroundAligned(aligned_wal_size);
  if (!mem_has_room || !wal_has_room) {
    static std::atomic<uint64_t> slow_prepare_trace_count{0};
    if (NoFDBEval11TraceRepeated(&slow_prepare_trace_count)) {
      NoFDBEval11ForegroundTrace(
          "slow_prepare sample=%lu db=%p owner=%u aligned_wal_size=%lu "
          "mem_has_room=%d wal_has_room=%d mem_bytes=%lu entries=%lu "
          "wal_epochs=%lu sealed_depth=%u active_wal_id=%lu "
          "active_wal_generation=%lu active_wal_offset=%lu\n",
          slow_prepare_trace_count.load(std::memory_order_relaxed),
          static_cast<void*>(this), owner_id, aligned_wal_size,
          mem_has_room ? 1 : 0, wal_has_room ? 1 : 0,
          active_mem == nullptr ? 0 : active_mem->GetInternalSize(),
          active_mem == nullptr ? 0 : active_mem->GetEntryCount(),
          owner->active.wal_epoch_count, owner->sealed_epochs.size(),
          active_wal == nullptr ? 0 : active_wal->wal_id(),
          active_wal == nullptr ? 0 : active_wal->generation(),
          active_wal == nullptr ? 0 : active_wal->append_lba_offset());
    }
  }

  if (!mem_has_room ||
      (!wal_has_room &&
       owner->active.wal_epoch_count >=
           NoFDBConfig::foreground_max_wal_epochs_per_memtable)) {
    status = SealOwnerMemtable(owner, thread_id);
  } else if (!wal_has_room) {
    status = RotateOwnerWAL(owner, thread_id);
  } else {
    status = Status::OK();
  }

  if (!status.ok()) {
    if (status.IsBusy()) {
      return Status::Busy("NoFDB owner foreground resources busy: " +
                          status.ToString());
    }
    return status;
  }
  return PrepareForegroundWriteTarget(aligned_wal_size, thread_id, owner_id, ctx);
}

Status NoFDBImpl::RotateOwnerWAL(NoFDBForegroundOwnerState* owner,
                                 uint64_t thread_id) {
  if (owner == nullptr || owner->wal_manager == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner WAL manager");
  }
  NoFDBWAL* before_wal =
      owner->published_wal.load(std::memory_order_acquire);
  if (before_wal == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL target is null");
  }
  Status status = CaptureOwnerWALRefForMemEpoch(owner, before_wal);
  if (!status.ok()) {
    return status;
  }

  NoFDBWAL* after_wal = nullptr;
  status = owner->wal_manager->NewThreadWAL(
      before_wal, &after_wal, thread_id, owner->next_wal_epoch_id);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: owner-local WAL rotation failed\n");
    return status;
  }
  PublishOwnerForegroundWAL(owner, after_wal);
  owner->active.wal_epoch_count++;
  owner->next_wal_epoch_id++;
  return Status::OK();
}

Status NoFDBImpl::SealOwnerMemtable(NoFDBForegroundOwnerState* owner,
                                    uint64_t thread_id) {
  if (owner == nullptr || owner->wal_manager == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner seal state");
  }
  if (owner->sealed_epochs.full()) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    NoFDBDiagnosticsRecordCounter("sealed_queue_full_count", 1);
    NoFDBDiagnosticsRecordCounter("sealed_queue_max_depth",
                                  owner->sealed_epochs.size());
#endif
    static std::atomic<uint64_t> sealed_full_trace_count{0};
    if (NoFDBEval11TraceRepeated(&sealed_full_trace_count)) {
      NoFDBEval11ForegroundTrace(
          "NoFDB foreground seal blocked: sample=%lu db=%p owner=%u "
          "reason=sealed_queue_full sealed_depth=%u mem_bytes=%lu "
          "entries=%lu wal_epochs=%lu\n",
          sealed_full_trace_count.load(std::memory_order_relaxed),
          static_cast<void*>(this), owner->owner_id,
          owner->sealed_epochs.size(),
          owner->active.memtable == nullptr
              ? 0
              : owner->active.memtable->GetInternalSize(),
          owner->active.memtable == nullptr
              ? 0
              : owner->active.memtable->GetEntryCount(),
          owner->active.wal_epoch_count);
    }
    return Status::Busy("NoFDB owner sealed MemTable queue is full");
  }
  if (!owner->wal_manager->WALAvailable()) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    NoFDBDiagnosticsRecordCounter("foreground_wal_unavailable_for_seal_count",
                                  1);
#endif
    static std::atomic<uint64_t> wal_unavailable_trace_count{0};
    if (NoFDBEval11TraceRepeated(&wal_unavailable_trace_count)) {
      NoFDBEval11ForegroundTrace(
          "NoFDB foreground seal blocked: sample=%lu db=%p owner=%u "
          "reason=wal_unavailable sealed_depth=%u mem_bytes=%lu "
          "entries=%lu wal_epochs=%lu\n",
          wal_unavailable_trace_count.load(std::memory_order_relaxed),
          static_cast<void*>(this), owner->owner_id,
          owner->sealed_epochs.size(),
          owner->active.memtable == nullptr
              ? 0
              : owner->active.memtable->GetInternalSize(),
          owner->active.memtable == nullptr
              ? 0
              : owner->active.memtable->GetEntryCount(),
          owner->active.wal_epoch_count);
    }
    return Status::Busy("NoFDB owner WAL epoch is unavailable for seal");
  }
  if (owner->active.memtable == nullptr ||
      owner->active.epoch_owner == nullptr) {
    return Status::InvalidArgument("NoFDB owner active MemTable is null");
  }

  NoFDBMemtable* replacement_mem =
      new NoFDBMemtable(options_, internal_comparator_,
                        memtable_target_size_bytes_);
  replacement_mem->Ref();
  std::unique_ptr<NoFDBForegroundEpoch> replacement_epoch(
      new NoFDBForegroundEpoch(replacement_mem, owner->next_mem_epoch_id));

  NoFDBWAL* old_wal = owner->published_wal.load(std::memory_order_acquire);
  Status status = CaptureOwnerWALRefForMemEpoch(owner, old_wal);
  if (!status.ok()) {
    replacement_mem->Unref();
    return status;
  }

  NoFDBWAL* replacement_wal = nullptr;
  status = owner->wal_manager->NewThreadWAL(
      old_wal, &replacement_wal, thread_id, owner->next_wal_epoch_id);
  if (!status.ok()) {
    replacement_mem->Unref();
    return status;
  }

  _lock_imm_and_version_ref->lock();
  NoFDBForegroundEpoch* old_epoch =
      owner->active.published_epoch.load(std::memory_order_acquire);
  if (old_epoch != nullptr) {
    old_epoch->StopAccepting();
    old_epoch->WaitUntilDrained();
  }
  if (owner->sealed_epochs.full()) {
    if (old_epoch != nullptr) {
      old_epoch->StartAccepting();
    }
    _lock_imm_and_version_ref->unlock();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    NoFDBDiagnosticsRecordCounter("sealed_queue_full_count", 1);
    NoFDBDiagnosticsRecordCounter("sealed_queue_max_depth",
                                  owner->sealed_epochs.size());
#endif
    replacement_mem->Unref();
    return Status::Busy("NoFDB owner sealed MemTable queue is full");
  }
  if (owner->active.memtable != nullptr) {
    owner->active.memtable->MarkImmutable();
  }

  NoFDBSealedMemtableEpoch sealed;
  sealed.owner_id = owner->owner_id;
  sealed.storage_stripe = owner->storage_stripe;
  sealed.memtable = owner->active.memtable;
  sealed.mem_epoch_id = owner->active.mem_epoch_id;
  sealed.epoch_state = std::move(owner->active.epoch_owner);
  sealed.protected_wals = std::move(owner->active.protected_wals);

  const uint64_t sealed_mem_epoch_id = sealed.mem_epoch_id;
  const uint64_t sealed_mem_bytes =
      sealed.memtable == nullptr ? 0 : sealed.memtable->GetInternalSize();
  const uint64_t sealed_entries =
      sealed.memtable == nullptr ? 0 : sealed.memtable->GetEntryCount();
  const uint64_t sealed_wal_epochs = owner->active.wal_epoch_count;
  status = owner->sealed_epochs.ProducerPush(std::move(sealed));
  if (!status.ok()) {
    owner->active.epoch_owner = std::move(sealed.epoch_state);
    owner->active.protected_wals = std::move(sealed.protected_wals);
    sealed.memtable = nullptr;
    sealed.mem_epoch_id = 0;
    if (old_epoch != nullptr) {
      old_epoch->StartAccepting();
    }
    _lock_imm_and_version_ref->unlock();
    bg_error_ = status;
    replacement_mem->Unref();
    return status;
  }
  NoFDBEval11ForegroundTrace(
      "NoFDB foreground seal committed: db=%p owner=%u sealed_mem_epoch=%lu "
      "sealed_depth=%u sealed_mem_bytes=%lu sealed_entries=%lu "
      "old_wal_epochs=%lu next_mem_epoch=%lu\n",
      static_cast<void*>(this), owner->owner_id, sealed_mem_epoch_id,
      owner->sealed_epochs.size(), sealed_mem_bytes, sealed_entries,
      sealed_wal_epochs,
      owner->next_mem_epoch_id);

  owner->active.owner_id = owner->owner_id;
  owner->active.storage_stripe = owner->storage_stripe;
  owner->active.memtable = replacement_mem;
  owner->active.mem_epoch_id = owner->next_mem_epoch_id++;
  owner->active.wal_epoch_count = 1;
  owner->active.epoch_owner = std::move(replacement_epoch);
  owner->active.published_epoch.store(owner->active.epoch_owner.get(),
                                      std::memory_order_release);
  PublishOwnerForegroundWAL(owner, replacement_wal);
  owner->next_wal_epoch_id++;
  _lock_imm_and_version_ref->unlock();
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
