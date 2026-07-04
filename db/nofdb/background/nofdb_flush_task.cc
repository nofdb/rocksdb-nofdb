#include "db/nofdb/background/nofdb_flush_task.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "rocksdb/slice.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint32_t kFlushReadyQueueLimit = 2;
constexpr uint32_t kFlushMaxAdmittedEpochs =
    NoFDBConfig::foreground_max_immutable_memtable_epochs;

bool NoFDBEval11FlushTraceEnabled() {
  static const bool enabled = []() {
    const char* raw = std::getenv("NOFDB_EVAL11_TRACE_FOREGROUND");
    return raw != nullptr && raw[0] != '\0' && std::strcmp(raw, "0") != 0 &&
           std::strcmp(raw, "false") != 0 &&
           std::strcmp(raw, "FALSE") != 0;
  }();
  return enabled;
}

void NoFDBEval11FlushTrace(const char* format, ...) {
  if (!NoFDBEval11FlushTraceEnabled()) {
    return;
  }
  std::fprintf(stderr, "[nofdb-eval11-flush] ");
  va_list ap;
  va_start(ap, format);
  std::vfprintf(stderr, format, ap);
  va_end(ap);
  std::fflush(stderr);
}

uint32_t ClampSSTableWriteBytes(uint64_t bytes) {
  return bytes > std::numeric_limits<uint32_t>::max()
             ? std::numeric_limits<uint32_t>::max()
             : static_cast<uint32_t>(bytes);
}

#ifdef NOFDB_ENABLE_DIAGNOSTICS
uint64_t NoFDBFlushNowMicros() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

void RecordFlushTiming(const char* counter, uint64_t value) {
  NoFDBDiagnosticsRecordCounter(counter, value);
}
#endif

}  // namespace

NoFDBFlushEpochTask::NoFDBFlushEpochTask() = default;

NoFDBFlushEpochTask::~NoFDBFlushEpochTask() { Reset(); }

void NoFDBFlushEpochTask::Init(uint32_t worker_id,
                               NoFDBBackgroundService* service) {
  worker_id_ = worker_id;
  service_ = service;
  reclaim_task_.Init(worker_id, service);
}

bool NoFDBFlushEpochTask::owns_owner(uint32_t owner_id) const {
  return active() && owner_ != nullptr && owner_->owner_id == owner_id;
}

uint32_t NoFDBFlushEpochTask::owner_id() const {
  return owner_ == nullptr ? std::numeric_limits<uint32_t>::max()
                           : owner_->owner_id;
}

bool NoFDBFlushEpochTask::TryStart(uint32_t owner_id, NoFDBBackgroundIO* io) {
  (void)io;
  if (active() || service_ == nullptr) {
    return false;
  }
  db_ = service_->db();
  if (db_ == nullptr || owner_id >= db_->foreground_owner_count_) {
    db_ = nullptr;
    return false;
  }
  NoFDBForegroundOwnerState* owner = db_->foreground_owners_[owner_id].get();
  if (owner == nullptr || owner->sealed_epochs.empty()) {
    db_ = nullptr;
    return false;
  }

  Status s = StartForOwner(owner);
  if (!s.ok()) {
    if (!s.IsBusy() && service_ != nullptr) {
      service_->SetFatalError(s);
    }
    Reset();
    return false;
  }
  return true;
}

Status NoFDBFlushEpochTask::StartForOwner(
    NoFDBForegroundOwnerState* owner) {
  assert(owner != nullptr);
  owner_ = owner;
  status_ = Status::OK();
  state_ = State::kActive;
  last_sst_complete_time_us_ = 0;

  Status s = AdmitEpochs();
  if (!s.ok()) {
    return s;
  }
  if (epochs_.empty()) {
    return Status::Busy("NoFDB owner has no sealed MemTable epoch");
  }
  NoFDBEval11FlushTrace(
      "NoFDB flush task start: db=%p worker=%u owner=%u admitted=%lu\n",
      static_cast<void*>(db_), worker_id_, owner_->owner_id, epochs_.size());
  return Status::OK();
}

bool NoFDBFlushEpochTask::Advance(NoFDBBackgroundIO* io) {
  if (!active()) {
    return false;
  }
  return AdvanceActive(io);
}

bool NoFDBFlushEpochTask::AdvanceActive(NoFDBBackgroundIO* io) {
  if (state_ == State::kIdle || state_ == State::kFailed) {
    return false;
  }
  if (io == nullptr || service_ == nullptr || db_ == nullptr ||
      owner_ == nullptr) {
    Fail(Status::InvalidArgument("invalid NoFDB flush task state"));
    return true;
  }
  io_owner_ = io;

  bool progress = false;
  Status s = AdmitEpochs();
  if (!s.ok() && !s.IsBusy()) {
    Fail(s);
    return true;
  }
  progress = s.ok() || progress;

  s = AdvanceFlushPipeline(io);
  if (!s.ok() && !s.IsBusy()) {
    Fail(s);
    return true;
  }
  progress = s.ok() || progress;

  s = AdvancePostPipeline(io);
  if (!s.ok() && !s.IsBusy()) {
    Fail(s);
    return true;
  }
  progress = s.ok() || progress;

  s = AdvanceReclaimPipeline(io);
  if (!s.ok() && !s.IsBusy()) {
    Fail(s);
    return true;
  }
  progress = s.ok() || progress;

  s = AdmitEpochs();
  if (!s.ok() && !s.IsBusy()) {
    Fail(s);
    return true;
  }
  progress = s.ok() || progress;

  if (PipelineDrained()) {
    status_ = Status::OK();
    ResetWorkingState();
    state_ = State::kIdle;
    return true;
  }
  return progress;
}

Status NoFDBFlushEpochTask::AdmitEpochs() {
  if (service_ == nullptr || owner_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush admission state");
  }
  bool admitted = false;
  while (epochs_.size() < kFlushMaxAdmittedEpochs) {
    const uint32_t offset = static_cast<uint32_t>(epochs_.size());
    NoFDBSealedMemtableEpoch* sealed =
        owner_->sealed_epochs.ConsumerPeek(offset);
    if (sealed == nullptr) {
      break;
    }
    Status s = AdmitOneEpoch(offset);
    if (!s.ok()) {
      return admitted ? Status::OK() : s;
    }
    admitted = true;
  }
  return admitted ? Status::OK()
                  : Status::Busy("NoFDB flush has no epoch to admit");
}

Status NoFDBFlushEpochTask::AdmitOneEpoch(uint32_t offset) {
  if (service_ == nullptr || owner_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush epoch admission");
  }
  NoFDBSealedMemtableEpoch* sealed =
      owner_->sealed_epochs.ConsumerPeek(offset);
  if (sealed == nullptr) {
    return Status::Busy("NoFDB sealed epoch offset is empty");
  }
  if (sealed->memtable == nullptr) {
    return Status::InvalidArgument("NoFDB sealed MemTable is null");
  }

  NoFDBBackgroundTask* task = nullptr;
  Status s = service_->AllocateTask(NoFDBBackgroundTaskKind::kFlushEpoch,
                                    NoFDBBackgroundTaskPriority::kNormal,
                                    &task);
  if (!s.ok()) {
    return s;
  }

  task->assigned_worker = worker_id_;
  task->owner_id = owner_->owner_id;
  task->epoch_id = sealed->mem_epoch_id;
  task->state = NoFDBBackgroundTaskState::kRunning;

  epochs_.emplace_back();
  NoFDBFlushEpochContext& epoch = epochs_.back();
  epoch.control_task = task;
  epoch.sealed = sealed;
  epoch.mem_epoch_id = sealed->mem_epoch_id;
  epoch.edit.reset(new NoFDBVersionEdit());
  epoch.committed_metas.reserve(8);
  NoFDBEval11FlushTrace(
      "NoFDB flush epoch admitted: db=%p worker=%u owner=%u mem_epoch=%lu "
      "mem_bytes=%lu entries=%lu admitted=%lu\n",
      static_cast<void*>(db_), worker_id_, owner_->owner_id,
      epoch.mem_epoch_id,
      sealed->memtable == nullptr ? 0 : sealed->memtable->GetInternalSize(),
      sealed->memtable == nullptr ? 0 : sealed->memtable->GetEntryCount(),
      epochs_.size());
  return Status::OK();
}

Status NoFDBFlushEpochTask::EnsureIterator(
    NoFDBFlushEpochContext* epoch) {
  if (epoch == nullptr) {
    return Status::InvalidArgument("NoFDB flush epoch is null");
  }
  if (epoch->iterator != nullptr) {
    return Status::OK();
  }
  if (epoch->sealed == nullptr || epoch->sealed->memtable == nullptr) {
    return Status::InvalidArgument("NoFDB flush MemTable is null");
  }
  epoch->iterator = epoch->sealed->memtable->NewIterator();
  if (epoch->iterator == nullptr) {
    return Status::IOError("NoFDB flush MemTable iterator allocation failed");
  }
  epoch->iterator->SeekToFirst();
  return Status::OK();
}

Status NoFDBFlushEpochTask::AdvanceFlushPipeline(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush pipeline I/O");
  }

  bool progress = false;
  Status s = CompleteInflightSSTableIO(io);
  if (!s.ok() && !s.IsBusy()) {
    return s;
  }
  progress = s.ok() || progress;

  s = SubmitReadySSTable(io);
  if (!s.ok() && !s.IsBusy()) {
    return s;
  }
  progress = s.ok() || progress;

  s = BuildReadySSTableIfPossible(io);
  if (!s.ok() && !s.IsBusy()) {
    return s;
  }
  progress = s.ok() || progress;

  s = SubmitReadySSTable(io);
  if (!s.ok() && !s.IsBusy()) {
    return s;
  }
  progress = s.ok() || progress;

  UpdateCompletedEpochs();
  return progress ? Status::OK()
                  : Status::Busy("NoFDB flush pipeline has no progress");
}

NoFDBFlushEpochContext* NoFDBFlushEpochTask::FindBuildableEpoch() {
  for (NoFDBFlushEpochContext& epoch : epochs_) {
    if (epoch.iterator_exhausted) {
      continue;
    }
    if (epoch.sealed == nullptr) {
      return nullptr;
    }
    if (epoch.sealed->epoch_state != nullptr &&
        epoch.sealed->epoch_state->in_flight() != 0) {
      return nullptr;
    }
    return &epoch;
  }
  return nullptr;
}

Status NoFDBFlushEpochTask::StartBuildSlot(
    NoFDBBackgroundIO* io, NoFDBFlushEpochContext* epoch) {
  if (io == nullptr || db_ == nullptr || db_->ss_manager_ == nullptr ||
      epoch == nullptr || epoch->sealed == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable builder input");
  }
  if (build_slot_.valid || build_slot_.io != nullptr) {
    return Status::InvalidArgument("NoFDB flush build slot already active");
  }

  const uint64_t max_bytes = NoFDBConfig::level_sstable_max_size_in_bytes[0];
  Status s = io->AllocateOutputSSTIO(max_bytes, &build_slot_.io);
  if (!s.ok()) {
    return s;
  }

  build_slot_.epoch = epoch;
  build_slot_.meta = SSMetaData();
  build_slot_.meta.level = 0;
  build_slot_.meta.L0.parallel_no = epoch->sealed->storage_stripe;
  build_slot_.desc = NoFDBSSTableWriteDescriptor();
  build_slot_.lba_range = {0, 0};
  build_slot_.lba_allocated = false;
  build_slot_.valid = true;

  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    ResetSlot(io, &build_slot_);
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }
  s = build_slot_.builder.Reset(
      &build_slot_.meta, static_cast<char*>(build_slot_.io->buffer()),
      build_slot_.io->buffer_capacity(), allocator->GetLbaSize(),
      NoFIOEngineSource::Flush);
  if (!s.ok()) {
    ResetSlot(io, &build_slot_);
  }
  return s;
}

Status NoFDBFlushEpochTask::BuildReadySSTableIfPossible(
    NoFDBBackgroundIO* io) {
  if (ready_slots_.size() >= kFlushReadyQueueLimit) {
    return Status::Busy("NoFDB flush ready queue is full");
  }
  NoFDBFlushEpochContext* epoch = FindBuildableEpoch();
  if (epoch == nullptr) {
    return Status::Busy("NoFDB flush has no buildable epoch");
  }
  Status s = EnsureIterator(epoch);
  if (!s.ok()) {
    return s;
  }
  if (!epoch->iterator->Valid()) {
    const uint64_t entry_count =
        epoch->sealed->memtable == nullptr
            ? 0
            : epoch->sealed->memtable->GetEntryCount();
    if (entry_count != 0) {
      return Status::Corruption(
          "NoFDB flush iterator is empty for a non-empty MemTable");
    }
    epoch->iterator_exhausted = true;
    return Status::OK();
  }
  if (!build_slot_.valid) {
    s = StartBuildSlot(io, epoch);
    if (!s.ok()) {
      return s;
    }
  } else if (build_slot_.epoch != epoch) {
    return Status::Busy("NoFDB flush build slot belongs to another epoch");
  }

  const uint64_t max_bytes = NoFDBConfig::level_sstable_max_size_in_bytes[0];
  while (epoch->iterator->Valid()) {
    const Slice key = epoch->iterator->key();
    const Slice value = epoch->iterator->value();
    if (build_slot_.builder.kv_count() > 0 &&
        build_slot_.builder.WouldExceed(key, value, max_bytes)) {
      return FinalizeBuildSlot();
    }
    s = build_slot_.builder.Apply(key, value);
    if (!s.ok()) {
      return s;
    }
    epoch->iterator->Next();
  }

  epoch->iterator_exhausted = true;
  if (build_slot_.builder.kv_count() > 0) {
    return FinalizeBuildSlot();
  }
  ResetSlot(io, &build_slot_);
  return Status::OK();
}

Status NoFDBFlushEpochTask::FinalizeBuildSlot() {
  if (!build_slot_.valid || build_slot_.io == nullptr || db_ == nullptr ||
      db_->ss_manager_ == nullptr || build_slot_.epoch == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable build state");
  }
  if (ready_slots_.size() >= kFlushReadyQueueLimit) {
    return Status::Busy("NoFDB flush ready queue is full");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  Status s = build_slot_.builder.Finalize(&build_slot_.desc);
  if (!s.ok()) {
    return s;
  }
  s = build_slot_.desc.Validate(allocator->GetLbaSize());
  if (!s.ok()) {
    return s;
  }
  s = allocator->AllocateSSTableAddr(0, build_slot_.lba_range);
  if (!s.ok()) {
    return s;
  }
  build_slot_.lba_allocated = true;
  build_slot_.desc.lba_start = build_slot_.lba_range.first;
  build_slot_.desc.lba_end = build_slot_.lba_range.second;
  SSMetaData::SetLBAInfo(build_slot_.desc.meta, build_slot_.desc.lba_start,
                         build_slot_.desc.lba_end);
  SSMetaData::SetLBAOffset(build_slot_.desc.meta,
                           build_slot_.desc.lba_offset_blocks);

  if (build_slot_.meta.version_no == 0) {
    build_slot_.meta.version_no = db_->versions_->NewSSNumber();
  }
  s = BuildRuntimeIndexForSlot(&build_slot_);
  if (!s.ok()) {
    ReturnSlotLBA(&build_slot_);
    return s;
  }

  ready_slots_.push_back(std::move(build_slot_));
  NoFDBEval11FlushTrace(
      "NoFDB flush SST built: db=%p worker=%u owner=%u mem_epoch=%lu "
      "sst_bytes=%lu kv_count=%lu ready=%lu\n",
      static_cast<void*>(db_), worker_id_,
      owner_ == nullptr ? 0 : owner_->owner_id,
      ready_slots_.back().epoch == nullptr ? 0
                                           : ready_slots_.back().epoch->mem_epoch_id,
      ready_slots_.back().desc.bytes,
      ready_slots_.back().builder.kv_count(), ready_slots_.size());
  build_slot_ = NoFDBFlushSSTableSlot();
  return Status::OK();
}

Status NoFDBFlushEpochTask::SubmitReadySSTable(NoFDBBackgroundIO* io) {
  if (ready_slots_.empty()) {
    return Status::Busy("NoFDB flush ready queue is empty");
  }
  if (inflight_slot_.valid) {
    return Status::Busy("NoFDB flush I/O lane is occupied");
  }
  NoFDBFlushSSTableSlot& slot = ready_slots_.front();
  if (!slot.valid || slot.epoch == nullptr || io == nullptr ||
      slot.io == nullptr || db_ == nullptr || db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable submit state");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  const uint64_t offset = slot.desc.lba_start * allocator->GetLbaSize();
  Status s = io->SubmitWrite(slot.io, offset,
                             ClampSSTableWriteBytes(slot.desc.bytes),
                             NoFIOEngineSource::Flush);
  if (!s.ok()) {
    return s;
  }
  NoFDBEval11FlushTrace(
      "NoFDB flush SST submit: db=%p worker=%u owner=%u mem_epoch=%lu "
      "offset=%lu bytes=%lu\n",
      static_cast<void*>(db_), worker_id_,
      owner_ == nullptr ? 0 : owner_->owner_id,
      slot.epoch == nullptr ? 0 : slot.epoch->mem_epoch_id, offset,
      ClampSSTableWriteBytes(slot.desc.bytes));
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  const uint64_t now_us = NoFDBFlushNowMicros();
  if (last_sst_complete_time_us_ != 0 && now_us >= last_sst_complete_time_us_) {
    RecordFlushTiming("sst_complete_to_next_submit_us",
                      now_us - last_sst_complete_time_us_);
  }
  slot.submit_time_us = now_us;
#endif
  slot.desc.io_handle = slot.io;
  inflight_slot_ = std::move(slot);
  ready_slots_.pop_front();
  return Status::OK();
}

Status NoFDBFlushEpochTask::CompleteInflightSSTableIO(
    NoFDBBackgroundIO* io) {
  if (!inflight_slot_.valid) {
    return Status::Busy("NoFDB flush SSTable I/O lane is empty");
  }
  if (io == nullptr || inflight_slot_.io == nullptr ||
      inflight_slot_.epoch == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush SSTable completion");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(inflight_slot_.io, &completion);
  if (!s.ok()) {
    return s;
  }
  if (completion == NoFIOCompletionStatus::InProgress) {
    return Status::Busy("NoFDB flush SSTable I/O in progress");
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(inflight_slot_.io, &result);
  if (!s.ok()) {
    ReturnSlotLBA(&inflight_slot_);
    ResetSlot(io, &inflight_slot_);
    return s;
  }
  if (result != NoFOpAck::Succeeded) {
    ReturnSlotLBA(&inflight_slot_);
    ResetSlot(io, &inflight_slot_);
    return Status::IOError("NoFDB flush SSTable I/O failed");
  }

#ifdef NOFDB_ENABLE_DIAGNOSTICS
  const uint64_t complete_us = NoFDBFlushNowMicros();
  inflight_slot_.complete_time_us = complete_us;
  if (inflight_slot_.submit_time_us != 0 &&
      complete_us >= inflight_slot_.submit_time_us) {
    const uint64_t io_us = complete_us - inflight_slot_.submit_time_us;
    RecordFlushTiming("sst_submit_to_complete_us", io_us);
    RecordFlushTiming("flush_io_inflight_time_us", io_us);
  }
  last_sst_complete_time_us_ = complete_us;
  inflight_slot_.epoch->last_sst_io_complete_time_us = complete_us;
#endif
  NoFDBFlushEpochContext* epoch = inflight_slot_.epoch;
  epoch->committed_metas.push_back(inflight_slot_.meta);
  NoFDBEval11FlushTrace(
      "NoFDB flush SST complete: db=%p worker=%u owner=%u mem_epoch=%lu "
      "sst_bytes=%lu committed_metas=%lu\n",
      static_cast<void*>(db_), worker_id_,
      owner_ == nullptr ? 0 : owner_->owner_id,
      epoch == nullptr ? 0 : epoch->mem_epoch_id, inflight_slot_.desc.bytes,
      epoch == nullptr ? 0 : epoch->committed_metas.size());
  inflight_slot_.lba_allocated = false;
  ResetSlot(io, &inflight_slot_);
  UpdateCompletedEpochs();
  return Status::OK();
}

bool NoFDBFlushEpochTask::HasPendingSSTableForEpoch(
    const NoFDBFlushEpochContext* epoch) const {
  if (epoch == nullptr) {
    return false;
  }
  if (build_slot_.valid && build_slot_.epoch == epoch) {
    return true;
  }
  if (inflight_slot_.valid && inflight_slot_.epoch == epoch) {
    return true;
  }
  for (const NoFDBFlushSSTableSlot& slot : ready_slots_) {
    if (slot.valid && slot.epoch == epoch) {
      return true;
    }
  }
  return false;
}

void NoFDBFlushEpochTask::UpdateCompletedEpochs() {
  for (NoFDBFlushEpochContext& epoch : epochs_) {
    if (!epoch.sst_io_done && epoch.iterator_exhausted &&
        !HasPendingSSTableForEpoch(&epoch)) {
      epoch.sst_io_done = true;
    }
  }
}

Status NoFDBFlushEpochTask::AdvancePostPipeline(NoFDBBackgroundIO* io) {
  (void)io;
  if (epochs_.empty()) {
    return Status::Busy("NoFDB flush has no post epoch");
  }
  return AdvanceFrontPostEpoch();
}

Status NoFDBFlushEpochTask::AdvanceFrontPostEpoch() {
  if (epochs_.empty()) {
    return Status::Busy("NoFDB flush post queue is empty");
  }
  NoFDBFlushEpochContext& epoch = epochs_.front();
  if (!epoch.sst_io_done) {
    return Status::Busy("NoFDB flush front epoch still has SST I/O");
  }

  if (!epoch.metadata_submitted) {
    return SubmitMetadataCommit(&epoch);
  }

  if (epoch.control_task == nullptr) {
    return Status::InvalidArgument("NoFDB flush control task missing");
  }
  if (epoch.control_task->state == NoFDBBackgroundTaskState::kFailed) {
    return epoch.control_task->status.ok()
               ? Status::IOError("NoFDB flush metadata commit failed")
               : epoch.control_task->status;
  }
  if (epoch.control_task->state != NoFDBBackgroundTaskState::kDone) {
    return Status::Busy("NoFDB flush metadata commit in progress");
  }

  Status s = FinishCommittedEpoch(&epoch);
  if (!s.ok()) {
    return s;
  }

  NoFDBPendingWALReclaim reclaim;
  reclaim.control_task = epoch.control_task;
  reclaim.epoch_id = epoch.mem_epoch_id;
  epoch.control_task = nullptr;
  pending_reclaims_.push_back(reclaim);
  ReleaseEpochResources(&epoch);
  epochs_.pop_front();
  return Status::OK();
}

Status NoFDBFlushEpochTask::AdvanceReclaimPipeline(NoFDBBackgroundIO* io) {
  if (pending_reclaims_.empty()) {
    return Status::Busy("NoFDB flush reclaim backlog is empty");
  }
  NoFDBPendingWALReclaim& reclaim = pending_reclaims_.front();
  if (!reclaim.started) {
    Status s = reclaim_task_.Start(db_, owner_, reclaim.epoch_id);
    if (!s.ok()) {
      return s;
    }
    reclaim.started = true;
    return Status::OK();
  }

  if (reclaim_task_.Advance(io) || reclaim_task_.done()) {
    if (!reclaim_task_.status().ok()) {
      Status s = reclaim_task_.status();
      reclaim_task_.Reset();
      return s;
    }
    if (!reclaim_task_.done()) {
      return Status::OK();
    }
    reclaim_task_.Reset();
    CompleteControlTask(&reclaim.control_task, Status::OK());
    pending_reclaims_.pop_front();
    return Status::OK();
  }
  return Status::Busy("NoFDB WAL reclaim in progress");
}

Status NoFDBFlushEpochTask::BuildRuntimeIndexForSlot(
    NoFDBFlushSSTableSlot* slot) {
  if (db_ == nullptr || db_->versions_ == nullptr ||
      db_->ss_manager_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush runtime index state");
  }
  if (slot == nullptr || !slot->valid || slot->meta.runtime_index != nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush runtime index slot");
  }
  NoFDBSSTableAllocator* allocator = db_->ss_manager_->GetSSTableAllocator();
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable allocator is null");
  }

  NoFDBSSTableView view;
  Status s = NoFDBSSTableFormat::Decode(
      slot->desc.data, slot->desc.bytes, &view,
      NoFDBSSTableBufferOwner::kNone);
  if (!s.ok()) {
    return s;
  }

  std::shared_ptr<SSTableIndexCompressed> iterator(new SSTableIndexCompressed(
      db_->versions_->icmp_.user_comparator(), view,
      slot->desc.lba_start * allocator->GetLbaSize(),
      allocator->GetLbaSize()));
  if (!iterator->ok()) {
    return Status::Corruption("NoFDB flush index build failed");
  }

  slot->meta.runtime_index = iterator;
  return Status::OK();
}

Status NoFDBFlushEpochTask::SubmitMetadataCommit(
    NoFDBFlushEpochContext* epoch) {
  if (service_ == nullptr || db_ == nullptr || db_->versions_ == nullptr ||
      epoch == nullptr || epoch->control_task == nullptr ||
      epoch->sealed == nullptr || epoch->edit == nullptr) {
    return Status::InvalidArgument("invalid NoFDB flush metadata commit state");
  }
  epoch->edit->Clear();
  if (!epoch->l0_version_assigned) {
    epoch->l0_version_no = db_->versions_->NewSSNumberL0();
    epoch->l0_version_assigned = true;
  }
  uint32_t added_definitions = 0;
  for (auto& meta : epoch->committed_metas) {
    if (meta.LBAInfo.lba_offset_ == 0) {
      continue;
    }
    if (meta.version_no == 0) {
      meta.version_no = db_->versions_->NewSSNumber();
    }
    meta.L0.version_no = epoch->l0_version_no;
    epoch->edit->AddSSDefinition(0, meta);
    ++added_definitions;
  }
  const uint64_t entry_count =
      epoch->sealed->memtable == nullptr
          ? 0
          : epoch->sealed->memtable->GetEntryCount();
  if (entry_count != 0 && added_definitions == 0) {
    return Status::Corruption(
        "NoFDB flush would commit a non-empty MemTable without SSTables");
  }
  Status s = db_->CaptureOwnerWALStateForMetadata(epoch->edit.get());
  if (!s.ok()) {
    return s;
  }

  NoFDBBackgroundTask* commit_task = nullptr;
  s = service_->AllocateTask(NoFDBBackgroundTaskKind::kMetadataCommit,
                             NoFDBBackgroundTaskPriority::kNormal,
                             &commit_task);
  if (!s.ok()) {
    return s;
  }
  commit_task->assigned_worker = worker_id_;
  commit_task->owner_id = owner_->owner_id;
  commit_task->epoch_id = epoch->mem_epoch_id;
  commit_task->commit.versions = db_->versions_;
  commit_task->commit.edit = epoch->edit.get();
  commit_task->commit.version_ref_lock = db_->_lock_imm_and_version_ref;
  commit_task->commit.owner_task = epoch->control_task;
  commit_task->commit.source_kind = NoFDBBackgroundTaskKind::kFlushEpoch;
  s = service_->SubmitMetadataCommit(worker_id_, commit_task);
  if (!s.ok()) {
    service_->CompleteTask(commit_task, s);
    return s;
  }
  epoch->control_task->state = NoFDBBackgroundTaskState::kWaitingCommit;
  epoch->metadata_submitted = true;
  return Status::OK();
}

Status NoFDBFlushEpochTask::FinishCommittedEpoch(
    NoFDBFlushEpochContext* epoch) {
  if (owner_ == nullptr || epoch == nullptr || epoch->sealed == nullptr) {
    return Status::InvalidArgument("invalid NoFDB committed flush state");
  }
  if (epoch->iterator != nullptr) {
    epoch->iterator->~InternalIterator();
    epoch->iterator = nullptr;
  }
  db_->_lock_imm_and_version_ref->lock();
  owner_->sealed_epochs.ConsumerPopFrontAfterCommit();
  db_->_lock_imm_and_version_ref->unlock();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  if (epoch->last_sst_io_complete_time_us != 0) {
    const uint64_t now_us = NoFDBFlushNowMicros();
    if (now_us >= epoch->last_sst_io_complete_time_us) {
      RecordFlushTiming("sst_complete_to_epoch_pop_us",
                        now_us - epoch->last_sst_io_complete_time_us);
    }
  }
#endif
  epoch->sealed = nullptr;
  return Status::OK();
}

void NoFDBFlushEpochTask::ReleaseSlotIO(NoFDBBackgroundIO* io,
                                        NoFDBFlushSSTableSlot* slot) {
  if (io != nullptr && slot != nullptr && slot->io != nullptr) {
    Status release_status = io->ReleaseIO(slot->io);
    if (!release_status.ok() && service_ != nullptr) {
      service_->SetFatalError(release_status);
    }
  }
  if (slot != nullptr) {
    slot->io = nullptr;
    slot->desc = NoFDBSSTableWriteDescriptor();
  }
}

void NoFDBFlushEpochTask::ReturnSlotLBA(NoFDBFlushSSTableSlot* slot) {
  if (slot == nullptr || !slot->lba_allocated || db_ == nullptr ||
      db_->ss_manager_ == nullptr ||
      db_->ss_manager_->GetSSTableAllocator() == nullptr) {
    return;
  }
  Status s = db_->ss_manager_->GetSSTableAllocator()->CollectSSTableAddr(
      0, slot->lba_range);
  if (!s.ok() && service_ != nullptr) {
    service_->SetFatalError(s);
  }
  slot->lba_allocated = false;
  slot->lba_range = {0, 0};
}

void NoFDBFlushEpochTask::ResetSlot(NoFDBBackgroundIO* io,
                                    NoFDBFlushSSTableSlot* slot) {
  if (slot == nullptr) {
    return;
  }
  if (slot->lba_allocated) {
    ReturnSlotLBA(slot);
  }
  slot->builder.Abandon();
  ReleaseSlotIO(io, slot);
  *slot = NoFDBFlushSSTableSlot();
}

void NoFDBFlushEpochTask::CompleteControlTask(
    NoFDBBackgroundTask** task, const Status& status) {
  if (task != nullptr && *task != nullptr && service_ != nullptr) {
    service_->CompleteTask(*task, status);
    *task = nullptr;
  }
}

void NoFDBFlushEpochTask::ReleaseEpochResources(
    NoFDBFlushEpochContext* epoch) {
  if (epoch == nullptr) {
    return;
  }
  if (epoch->iterator != nullptr) {
    epoch->iterator->~InternalIterator();
    epoch->iterator = nullptr;
  }
  epoch->committed_metas.clear();
  if (epoch->control_task != nullptr &&
      epoch->control_task->state == NoFDBBackgroundTaskState::kWaitingCommit) {
    // The metadata commit lane may still hold commit.edit.  Do not free it on
    // the fatal/reset path; a bounded leak is safer than a dangling edit.
    (void)epoch->edit.release();
  } else if (epoch->edit != nullptr) {
    epoch->edit->Clear();
    epoch->edit.reset();
  }
  epoch->sealed = nullptr;
}

void NoFDBFlushEpochTask::Fail(const Status& status) {
  NoFDBEval11FlushTrace(
      "NoFDB flush task failed: db=%p worker=%u owner=%u status=%s\n",
      static_cast<void*>(db_), worker_id_,
      owner_ == nullptr ? std::numeric_limits<uint32_t>::max()
                        : owner_->owner_id,
      status.ToString().c_str());
  status_ = status.ok() ? Status::IOError("NoFDB flush task failed") : status;
  if (service_ != nullptr) {
    service_->SetFatalError(status_);
  }
  state_ = State::kFailed;
  ResetWorkingState();
  state_ = State::kIdle;
}

void NoFDBFlushEpochTask::ResetWorkingState() {
  ResetSlot(io_owner_, &build_slot_);
  for (NoFDBFlushSSTableSlot& slot : ready_slots_) {
    ResetSlot(io_owner_, &slot);
  }
  ready_slots_.clear();
  ResetSlot(io_owner_, &inflight_slot_);

  for (NoFDBFlushEpochContext& epoch : epochs_) {
    if (epoch.control_task != nullptr &&
        epoch.control_task->state != NoFDBBackgroundTaskState::kWaitingCommit) {
      CompleteControlTask(&epoch.control_task,
                          Status::Aborted("NoFDB flush reset"));
    }
    ReleaseEpochResources(&epoch);
  }
  epochs_.clear();

  for (NoFDBPendingWALReclaim& reclaim : pending_reclaims_) {
    CompleteControlTask(&reclaim.control_task,
                        Status::Aborted("NoFDB flush reclaim reset"));
  }
  pending_reclaims_.clear();
  reclaim_task_.Reset();

  last_sst_complete_time_us_ = 0;
  owner_ = nullptr;
  io_owner_ = nullptr;
  db_ = nullptr;
}

bool NoFDBFlushEpochTask::PipelineDrained() const {
  return epochs_.empty() && ready_slots_.empty() && !build_slot_.valid &&
         !inflight_slot_.valid && pending_reclaims_.empty() &&
         !reclaim_task_.active();
}

void NoFDBFlushEpochTask::Reset() {
  ResetWorkingState();
  status_ = Status::OK();
  state_ = State::kIdle;
}

}  // namespace ROCKSDB_NAMESPACE
