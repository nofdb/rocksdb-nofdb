#include "db/nofdb/meta/nofdb_manifest.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>
#include <vector>

#include <spdk/env.h>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/io/nof_recovery_io.h"
#include "db/nofdb/meta/nofdb_current_pointer.h"
#include "db/nofdb/meta/nofdb_metadata_codec.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

void NoFDBManifestAsyncCommitContext::Reset() {
  kind = NoFDBManifestAsyncCommitKind::kNone;
  state = NoFDBManifestAsyncCommitState::kFree;
  append_plan.Reset();
  io_handle = nullptr;
  next_segment = 0;
  record_start_lba = 0;
  record_lba_count = 0;
  current_pointer_slot = 0;
  current_pointer = nofdb_metadata::NoFDBCurrentPointerRecord();
  status = Status::OK();
}

NoFDBManifest::NoFDBManifest(const NOFLOG::DeviceInfo& info,
                             uint64_t min_lba, uint64_t max_lba,
                             NoFClient* nof_client)
    : _metadata_log_min_lba(min_lba + 2),
      _metadata_log_max_lba(max_lba),
      _nof_client(nof_client),
      _log(info, min_lba + 2, max_lba),
      _min_lba(min_lba),
      _max_lba(max_lba),
      _lba_size(info.lba_size) {
  assert(_max_lba < info.lba_cap);
  assert(_min_lba + 2 < _max_lba);
}

NoFDBManifest::~NoFDBManifest() {}

uint64_t NoFDBManifest::CurrentPointerSlotLBA(uint32_t slot) const {
  return _min_lba + (slot & 1U);
}

void NoFDBManifest::ClearPointerSlots() {
  pointer_slots_ = {};
  pointer_slot_valid_ = {};
}

void NoFDBManifest::MarkPointerSlotValid(
    uint32_t slot,
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer) {
  const uint32_t normalized_slot = slot & 1U;
  pointer_slots_[normalized_slot] = pointer;
  pointer_slot_valid_[normalized_slot] = true;
}

Status NoFDBManifest::ReadCurrentPointerSlot(
    NoFDBRecoveryIO* reader, uint32_t slot, void* buffer) {
  if (reader == nullptr || buffer == nullptr) {
    return Status::InvalidArgument("NoFDB current pointer read argument null");
  }
  return reader->ReadRange(
      CurrentPointerSlotLBA(slot) * _lba_size, buffer, _lba_size,
      NoFIOEngineSource::Metadata);
}

bool NoFDBManifest::PointerCheckpointRange(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
    MetadataRingRange* range) const {
  if (pointer.checkpoint_lba_count == 0) {
    return false;
  }
  if (range != nullptr) {
    range->start_lba = pointer.checkpoint_start_lba;
    range->lba_count = pointer.checkpoint_lba_count;
  }
  return true;
}

bool NoFDBManifest::PointerDeltaRange(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
    MetadataRingRange* range) const {
  if (pointer.delta_lba_count == 0) {
    return false;
  }
  if (range != nullptr) {
    range->start_lba = pointer.delta_start_lba;
    range->lba_count = pointer.delta_lba_count;
  }
  return true;
}

Status NoFDBManifest::ValidatePointerRangeInMetadataLog(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer) const {
  const uint64_t capacity = _metadata_log_max_lba - _metadata_log_min_lba;
  auto validate_lba = [&](uint64_t lba) -> bool {
    return lba >= _metadata_log_min_lba && lba < _metadata_log_max_lba;
  };
  auto validate_range = [&](const MetadataRingRange& range) -> bool {
    return range.lba_count != 0 && range.lba_count <= capacity &&
           validate_lba(range.start_lba);
  };

  if (pointer.metadata_epoch == 0 ||
      pointer.checkpoint_epoch > pointer.metadata_epoch ||
      !validate_lba(pointer.metadata_log_head_lba) ||
      !validate_lba(pointer.metadata_log_tail_lba)) {
    return Status::Corruption("NoFDB metadata current pointer invalid");
  }

  MetadataRingRange checkpoint_range;
  if (!PointerCheckpointRange(pointer, &checkpoint_range) ||
      !validate_range(checkpoint_range)) {
    return Status::Corruption("NoFDB metadata checkpoint range invalid");
  }

  MetadataRingRange delta_range;
  if (PointerDeltaRange(pointer, &delta_range) &&
      !validate_range(delta_range)) {
    return Status::Corruption("NoFDB metadata delta range invalid");
  }
  return Status::OK();
}

uint64_t NoFDBManifest::RingDistanceToHead(uint64_t lba) const {
  const uint64_t head = _log.GetWriteHead();
  if (head >= lba) {
    return head - lba;
  }
  return (_metadata_log_max_lba - lba) + (head - _metadata_log_min_lba);
}

Status NoFDBManifest::RefreshRingTailForProtectedPointers() {
  bool has_protected_range = false;
  uint64_t protected_tail = 0;
  uint64_t max_distance = 0;
  for (uint32_t slot = 0; slot < pointer_slots_.size(); ++slot) {
    if (!pointer_slot_valid_[slot]) {
      continue;
    }
    Status s = ValidatePointerRangeInMetadataLog(pointer_slots_[slot]);
    if (!s.ok()) {
      return s;
    }
    MetadataRingRange checkpoint_range;
    if (!PointerCheckpointRange(pointer_slots_[slot], &checkpoint_range)) {
      continue;
    }
    const uint64_t distance = RingDistanceToHead(checkpoint_range.start_lba);
    if (!has_protected_range || distance > max_distance) {
      has_protected_range = true;
      max_distance = distance;
      protected_tail = checkpoint_range.start_lba;
    }
  }
  if (!has_protected_range) {
    return Status::OK();
  }
  return FromStatus(_log.SetWriteTailForOverwrite(protected_tail));
}

Status NoFDBManifest::StartAsyncAppendMetadataRecord(
    const Slice& aligned_record, NoFDBBackgroundIO* io,
    NoFDBManifestAsyncCommitContext* ctx) {
  if (io == nullptr || ctx == nullptr || aligned_record.data() == nullptr) {
    return Status::InvalidArgument("NoFDB metadata append argument null");
  }
  if (ctx->state != NoFDBManifestAsyncCommitState::kFree) {
    return Status::InvalidArgument("NoFDB metadata append context busy");
  }
  if (aligned_record.empty() || aligned_record.size() % _lba_size != 0 ||
      aligned_record.size() > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("NoFDB metadata record alignment invalid");
  }

  Status s = RefreshRingTailForProtectedPointers();
  if (!s.ok()) {
    return s;
  }

  NOFLOG::NOFCircleLogAsyncAppendPlan plan;
  NOFLOG::NOFLOGStatus plan_status =
      _log.PrepareAsyncAppendPlan(aligned_record.size(), true, &plan);
  if (plan_status != NOFLOG::NOFLOGStatus::Success) {
    return FromStatus(plan_status);
  }
  if (plan.segment_count == 0) {
    return Status::Corruption("NoFDB metadata append plan empty");
  }

  NoFDBBackgroundIOHandle* handle = nullptr;
  s = io->AllocateReadWindowIO(aligned_record.size(), &handle);
  if (!s.ok()) {
    return s;
  }
  if (handle->buffer_capacity() < aligned_record.size()) {
    io->ReleaseIO(handle);
    return Status::InvalidArgument("NoFDB metadata DMA buffer too small");
  }
  std::memcpy(handle->buffer(), aligned_record.data(), aligned_record.size());

  ctx->Reset();
  ctx->kind = NoFDBManifestAsyncCommitKind::kMetadataRecord;
  ctx->state = NoFDBManifestAsyncCommitState::kSubmitted;
  ctx->append_plan = plan;
  ctx->io_handle = handle;
  ctx->next_segment = 0;
  ctx->record_start_lba = plan.segments[0].lba;
  ctx->record_lba_count = plan.data_lbas;
  ctx->status = Status::OK();

  s = SubmitAsyncMetadataSegment(io, ctx);
  if (!s.ok()) {
    io->ReleaseIO(handle);
    ctx->Reset();
    return s;
  }
  return Status::OK();
}

Status NoFDBManifest::StartAsyncPublishCurrentPointer(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
    NoFDBBackgroundIO* io, NoFDBManifestAsyncCommitContext* ctx) {
  if (io == nullptr || ctx == nullptr) {
    return Status::InvalidArgument("NoFDB current pointer argument null");
  }
  if (ctx->state != NoFDBManifestAsyncCommitState::kFree) {
    return Status::InvalidArgument("NoFDB current pointer context busy");
  }

  NoFDBBackgroundIOHandle* handle = nullptr;
  Status s = io->AllocateReadWindowIO(_lba_size, &handle);
  if (!s.ok()) {
    return s;
  }
  if (handle->buffer_capacity() < _lba_size) {
    io->ReleaseIO(handle);
    return Status::InvalidArgument("NoFDB current pointer DMA too small");
  }

  const uint32_t next_slot =
      active_current_slot_ < 0 ? 0U : static_cast<uint32_t>(1 - active_current_slot_);
  s = nofdb_metadata::EncodeCurrentPointerSlot(
      pointer, _lba_size, static_cast<char*>(handle->buffer()),
      handle->buffer_capacity());
  if (!s.ok()) {
    io->ReleaseIO(handle);
    return s;
  }

  ctx->Reset();
  ctx->kind = NoFDBManifestAsyncCommitKind::kCurrentPointer;
  ctx->state = NoFDBManifestAsyncCommitState::kSubmitted;
  ctx->io_handle = handle;
  ctx->current_pointer_slot = next_slot;
  ctx->current_pointer = pointer;
  ctx->status = Status::OK();

  return io->SubmitWrite(handle, CurrentPointerSlotLBA(next_slot) * _lba_size,
                         static_cast<uint32_t>(_lba_size),
                         NoFIOEngineSource::Metadata);
}

Status NoFDBManifest::SubmitAsyncMetadataSegment(
    NoFDBBackgroundIO* io, NoFDBManifestAsyncCommitContext* ctx) {
  if (io == nullptr || ctx == nullptr || ctx->io_handle == nullptr ||
      ctx->next_segment >= ctx->append_plan.segment_count) {
    return Status::InvalidArgument("invalid NoFDB metadata append segment");
  }
  const NOFLOG::NOFCircleLogAsyncAppendSegment& segment =
      ctx->append_plan.segments[ctx->next_segment];
  if (segment.size == 0 ||
      segment.size > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("invalid NoFDB metadata segment size");
  }
  char* buffer = static_cast<char*>(ctx->io_handle->buffer()) +
                 segment.buffer_offset;
  return io->SubmitWrite(ctx->io_handle, segment.lba * _lba_size,
                         static_cast<uint32_t>(segment.size), buffer,
                         NoFIOEngineSource::Metadata);
}

Status NoFDBManifest::PollAsyncCommit(
    NoFDBBackgroundIO* io, NoFDBManifestAsyncCommitContext* ctx, bool* done) {
  if (io == nullptr || ctx == nullptr || done == nullptr) {
    return Status::InvalidArgument("NoFDB metadata poll argument null");
  }
  *done = false;
  if (ctx->state != NoFDBManifestAsyncCommitState::kSubmitted ||
      ctx->io_handle == nullptr) {
    return Status::InvalidArgument("NoFDB metadata context inactive");
  }

  NoFIOCompletionStatus completion_status = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(ctx->io_handle, &completion_status);
  if (!s.ok()) {
    ctx->status = s;
    ctx->state = NoFDBManifestAsyncCommitState::kFailed;
    io->ReleaseIO(ctx->io_handle);
    ctx->io_handle = nullptr;
    *done = true;
    return s;
  }
  if (completion_status == NoFIOCompletionStatus::InProgress) {
    return Status::OK();
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(ctx->io_handle, &result);
  if (!s.ok() || result != NoFOpAck::Succeeded) {
    ctx->status = s.ok() ? Status::IOError("NoFDB metadata I/O failed") : s;
    ctx->state = NoFDBManifestAsyncCommitState::kFailed;
    io->ReleaseIO(ctx->io_handle);
    ctx->io_handle = nullptr;
    *done = true;
    return ctx->status;
  }

  if (ctx->kind == NoFDBManifestAsyncCommitKind::kMetadataRecord) {
    ++ctx->next_segment;
    if (ctx->next_segment < ctx->append_plan.segment_count) {
      s = SubmitAsyncMetadataSegment(io, ctx);
      if (!s.ok()) {
        ctx->status = s;
        ctx->state = NoFDBManifestAsyncCommitState::kFailed;
        io->ReleaseIO(ctx->io_handle);
        ctx->io_handle = nullptr;
        *done = true;
        return s;
      }
      return Status::OK();
    }
  }

  s = FinishAsyncCommit(ctx);
  Status release_status = io->ReleaseIO(ctx->io_handle);
  ctx->io_handle = nullptr;
  if (!s.ok()) {
    ctx->status = s;
    ctx->state = NoFDBManifestAsyncCommitState::kFailed;
    *done = true;
    return s;
  }
  if (!release_status.ok()) {
    ctx->status = release_status;
    ctx->state = NoFDBManifestAsyncCommitState::kFailed;
    *done = true;
    return release_status;
  }
  ctx->status = Status::OK();
  ctx->state = NoFDBManifestAsyncCommitState::kDone;
  *done = true;
  return Status::OK();
}

Status NoFDBManifest::FinishAsyncCommit(
    NoFDBManifestAsyncCommitContext* ctx) {
  if (ctx == nullptr) {
    return Status::InvalidArgument("NoFDB metadata finish null");
  }
  switch (ctx->kind) {
    case NoFDBManifestAsyncCommitKind::kMetadataRecord:
      return FromStatus(_log.CompleteAsyncAppend(ctx->append_plan));
    case NoFDBManifestAsyncCommitKind::kCurrentPointer:
      current_pointer_ = ctx->current_pointer;
      active_current_slot_ = static_cast<int>(ctx->current_pointer_slot);
      MarkPointerSlotValid(ctx->current_pointer_slot, ctx->current_pointer);
      return Status::OK();
    case NoFDBManifestAsyncCommitKind::kNone:
    default:
      return Status::InvalidArgument("invalid NoFDB metadata commit kind");
  }
}

Status NoFDBManifest::BuildNextPointerForDelta(
    uint64_t metadata_epoch, uint64_t record_start_lba,
    uint64_t record_lba_count,
    nofdb_metadata::NoFDBCurrentPointerRecord* pointer) const {
  if (pointer == nullptr || record_lba_count == 0) {
    return Status::InvalidArgument("NoFDB delta pointer argument invalid");
  }
  if (metadata_epoch <= current_pointer_.metadata_epoch) {
    return Status::InvalidArgument("NoFDB metadata epoch did not advance");
  }
  nofdb_metadata::NoFDBCurrentPointerRecord next = current_pointer_;
  next.metadata_epoch = metadata_epoch;
  if (next.delta_lba_count == 0) {
    next.delta_start_lba = record_start_lba;
    next.delta_lba_count = record_lba_count;
  } else {
    next.delta_lba_count += record_lba_count;
  }
  next.metadata_log_head_lba = _log.GetWriteHead();
  next.metadata_log_tail_lba = _log.GetWriteTail();
  next.owner_state_epoch = metadata_epoch;
  *pointer = next;
  return Status::OK();
}

Status NoFDBManifest::BuildNextPointerForCheckpoint(
    uint64_t metadata_epoch, uint64_t checkpoint_start_lba,
    uint64_t checkpoint_lba_count,
    nofdb_metadata::NoFDBCurrentPointerRecord* pointer) const {
  if (pointer == nullptr || checkpoint_lba_count == 0) {
    return Status::InvalidArgument("NoFDB checkpoint pointer argument invalid");
  }
  nofdb_metadata::NoFDBCurrentPointerRecord next;
  next.metadata_epoch = metadata_epoch;
  next.checkpoint_epoch = metadata_epoch;
  next.checkpoint_start_lba = checkpoint_start_lba;
  next.checkpoint_lba_count = checkpoint_lba_count;
  next.delta_start_lba = 0;
  next.delta_lba_count = 0;
  next.metadata_log_head_lba = _log.GetWriteHead();
  next.metadata_log_tail_lba = _log.GetWriteTail();
  next.owner_state_epoch = metadata_epoch;
  *pointer = next;
  return Status::OK();
}

Status NoFDBManifest::ReadMetadataRange(uint64_t start_lba,
                                        uint64_t lba_count,
                                        std::string* out) {
  if (out == nullptr || lba_count == 0) {
    return Status::InvalidArgument("NoFDB metadata read range invalid");
  }
  if (start_lba < _metadata_log_min_lba || start_lba >= _metadata_log_max_lba) {
    return Status::Corruption("NoFDB metadata range start invalid");
  }
  const uint64_t bytes = lba_count * _lba_size;
  out->assign(bytes, '\0');

  NoFDBRecoveryIO reader(_nof_client);
  Status prepare_status = reader.Prepare(1);
  if (!prepare_status.ok()) {
    return prepare_status;
  }
  const uint64_t scratch_bytes =
      std::min<uint64_t>(bytes, NoFDBConfig::metadata_record_dma_buffer_size);
  if (scratch_bytes == 0 || scratch_bytes % _lba_size != 0) {
    return Status::InvalidArgument("NoFDB metadata recovery scratch invalid");
  }
  void* scratch = spdk_dma_zmalloc(scratch_bytes, _lba_size, nullptr);
  if (scratch == nullptr) {
    return Status::IOError("NoFDB metadata recovery DMA allocation failed");
  }

  uint64_t remaining_lbas = lba_count;
  uint64_t current_lba = start_lba;
  uint64_t buffer_offset = 0;
  Status status = Status::OK();
  while (remaining_lbas != 0) {
    const uint64_t lbas_until_end = _metadata_log_max_lba - current_lba;
    const uint64_t scratch_lbas = scratch_bytes / _lba_size;
    const uint64_t step_lbas =
        std::min(std::min(remaining_lbas, lbas_until_end), scratch_lbas);
    const uint64_t step_bytes = step_lbas * _lba_size;
    status = reader.ReadRange(current_lba * _lba_size, scratch, step_bytes,
                              NoFIOEngineSource::Metadata);
    if (!status.ok()) {
      break;
    }
    std::memcpy(&(*out)[buffer_offset], scratch, step_bytes);
    remaining_lbas -= step_lbas;
    buffer_offset += step_bytes;
    current_lba += step_lbas;
    if (current_lba == _metadata_log_max_lba) {
      current_lba = _metadata_log_min_lba;
    }
  }
  spdk_dma_free(scratch);
  return status;
}

Status NoFDBManifest::ValidateMetadataChain(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
    nofdb_metadata::NoFDBMetadataRecoveredState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB metadata recovery state null");
  }
  nofdb_metadata::NoFDBMetadataRecoveredState candidate;
  candidate.pointer = pointer;

  Status s = ValidatePointerRangeInMetadataLog(pointer);
  if (!s.ok()) {
    return s;
  }

  s = ReadMetadataRange(pointer.checkpoint_start_lba,
                        pointer.checkpoint_lba_count,
                        &candidate.checkpoint_record);
  if (!s.ok()) {
    return s;
  }
  nofdb_metadata::NoFDBMetadataCheckpointHeader checkpoint_header;
  s = nofdb_metadata::DecodeCheckpointHeader(
      candidate.checkpoint_record.data(), candidate.checkpoint_record.size(),
      _lba_size, &checkpoint_header);
  if (!s.ok()) {
    return s;
  }
  if (checkpoint_header.metadata_epoch != pointer.checkpoint_epoch) {
    return Status::Corruption("NoFDB checkpoint epoch mismatch");
  }
  const uint64_t checkpoint_lbas =
      nofdb_metadata::AlignMetadataSize(
          nofdb_metadata::kCheckpointHeaderSize +
              checkpoint_header.body_length,
          _lba_size) /
      _lba_size;
  if (checkpoint_lbas != pointer.checkpoint_lba_count) {
    return Status::Corruption("NoFDB checkpoint range mismatch");
  }

  uint64_t recovered_epoch = checkpoint_header.metadata_epoch;
  if (pointer.delta_lba_count != 0) {
    std::string delta_range;
    s = ReadMetadataRange(pointer.delta_start_lba, pointer.delta_lba_count,
                          &delta_range);
    if (!s.ok()) {
      return s;
    }
    uint64_t offset = 0;
    while (offset + nofdb_metadata::kDeltaHeaderSize <= delta_range.size()) {
      nofdb_metadata::NoFDBMetadataDeltaHeader delta_header;
      s = nofdb_metadata::DecodeDeltaHeader(
          delta_range.data() + offset, delta_range.size() - offset, _lba_size,
          &delta_header);
      if (!s.ok()) {
        return s;
      }
      if (delta_header.previous_epoch != recovered_epoch) {
        return Status::Corruption("NoFDB metadata delta chain broken");
      }
      const uint64_t delta_lbas =
          nofdb_metadata::AlignMetadataSize(
              nofdb_metadata::kDeltaHeaderSize + delta_header.body_length,
              _lba_size) /
          _lba_size;
      const uint64_t delta_bytes = delta_lbas * _lba_size;
      if (delta_bytes == 0 || offset + delta_bytes > delta_range.size()) {
        return Status::Corruption("NoFDB metadata delta range invalid");
      }
      candidate.delta_records.push_back(
          delta_range.substr(offset, delta_bytes));
      recovered_epoch = delta_header.metadata_epoch;
      offset += delta_bytes;
      if (recovered_epoch == pointer.metadata_epoch) {
        break;
      }
    }
  }
  if (recovered_epoch != pointer.metadata_epoch) {
    return Status::Corruption("NoFDB metadata final epoch mismatch");
  }

  *state = std::move(candidate);
  return Status::OK();
}

Status NoFDBManifest::RecoverPublishedMetadata(
    nofdb_metadata::NoFDBMetadataRecoveredState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB metadata recovery output null");
  }
  ClearPointerSlots();

  std::vector<std::pair<nofdb_metadata::NoFDBCurrentPointerRecord, uint32_t>>
      candidates;
  NoFDBRecoveryIO reader(_nof_client);
  Status prepare_status = reader.Prepare(1);
  if (!prepare_status.ok()) {
    return prepare_status;
  }
  void* slot_buffer = spdk_dma_zmalloc(_lba_size, _lba_size, nullptr);
  if (slot_buffer == nullptr) {
    return Status::IOError("NoFDB metadata current pointer DMA allocation failed");
  }
  for (uint32_t slot = 0; slot < 2; ++slot) {
    Status read_status = ReadCurrentPointerSlot(&reader, slot, slot_buffer);
    if (!read_status.ok()) {
      continue;
    }
    nofdb_metadata::NoFDBCurrentPointerRecord pointer;
    Status s = nofdb_metadata::DecodeCurrentPointerSlot(
        static_cast<const char*>(slot_buffer), _lba_size, _lba_size, &pointer);
    if (s.ok()) {
      candidates.push_back(std::make_pair(pointer, slot));
    }
  }
  spdk_dma_free(slot_buffer);
  std::sort(candidates.begin(), candidates.end(),
            [](const auto& a, const auto& b) {
              return a.first.metadata_epoch > b.first.metadata_epoch;
            });

  struct ValidCandidate {
    nofdb_metadata::NoFDBCurrentPointerRecord pointer;
    uint32_t slot = 0;
    nofdb_metadata::NoFDBMetadataRecoveredState recovered;
  };
  std::vector<ValidCandidate> valid_candidates;
  for (const auto& candidate : candidates) {
    nofdb_metadata::NoFDBMetadataRecoveredState recovered;
    Status s = ValidateMetadataChain(candidate.first, &recovered);
    if (!s.ok()) {
      continue;
    }
    MarkPointerSlotValid(candidate.second, candidate.first);
    valid_candidates.push_back(
        {candidate.first, candidate.second, std::move(recovered)});
  }
  if (valid_candidates.empty()) {
    return Status::NotFound("NoFDB metadata current pointer not found");
  }

  const ValidCandidate& chosen = valid_candidates.front();
  Status recover_log = FromStatus(_log.RecoverPointers(
      chosen.pointer.metadata_log_head_lba,
      chosen.pointer.metadata_log_tail_lba));
  if (!recover_log.ok()) {
    return recover_log;
  }
  current_pointer_ = chosen.pointer;
  active_current_slot_ = static_cast<int>(chosen.slot);
  *state = chosen.recovered;
  return Status::OK();
}

Status NoFDBManifest::WriteReplicatedRangeForFreshOpen(uint64_t byte_offset,
                                                       void* buffer,
                                                       uint64_t size) {
  if (_nof_client == nullptr || buffer == nullptr || size == 0 ||
      size > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
    return Status::InvalidArgument("invalid NoFDB metadata local write range");
  }
  if (_nof_client->prepare_local_io(1) != 0) {
    return Status::IOError("NoFDB metadata prepare_local_io failed");
  }

  NoFSubmitCheckOp op;
  NoFIOHandle handle;
  int rc = _nof_client->submit_prepared_local_replicated_write(
      &op, byte_offset, static_cast<uint32_t>(size), buffer, &handle,
      NoFIOEngineSource::Metadata);
  if (rc != 0) {
    _nof_client->finish_local_io_epoch();
    return Status::IOError("NoFDB metadata local write submit failed");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  for (;;) {
    _nof_client->poll_local_completions(0);
    completion = _nof_client->check_local_completion(handle);
    if (completion != NoFIOCompletionStatus::InProgress) {
      break;
    }
    port::AsmVolatilePause();
  }
  _nof_client->reap_prepared_local_io(&handle);
  if (_nof_client->finish_local_io_epoch() != 0) {
    return Status::IOError("NoFDB metadata local write epoch not idle");
  }
  if (completion != NoFIOCompletionStatus::Succeeded) {
    return Status::IOError("NoFDB metadata local write failed");
  }
  return Status::OK();
}

Status NoFDBManifest::WriteCurrentPointerForFreshOpen(
    const nofdb_metadata::NoFDBCurrentPointerRecord& pointer, uint32_t slot) {
  void* buffer = spdk_dma_zmalloc(_lba_size, _lba_size, nullptr);
  if (buffer == nullptr) {
    return Status::IOError("NoFDB current pointer DMA allocation failed");
  }
  Status s = nofdb_metadata::EncodeCurrentPointerSlot(
      pointer, _lba_size, static_cast<char*>(buffer), _lba_size);
  if (s.ok()) {
    s = WriteReplicatedRangeForFreshOpen(CurrentPointerSlotLBA(slot) * _lba_size,
                                         buffer, _lba_size);
  }
  spdk_dma_free(buffer);
  if (s.ok()) {
    current_pointer_ = pointer;
    active_current_slot_ = static_cast<int>(slot & 1U);
    MarkPointerSlotValid(slot, pointer);
  }
  return s;
}

Status NoFDBManifest::WriteInitialCheckpointForFreshOpen(
    const Slice& aligned_checkpoint_record) {
  if (aligned_checkpoint_record.empty() ||
      aligned_checkpoint_record.size() % _lba_size != 0) {
    return Status::InvalidArgument("NoFDB initial checkpoint alignment invalid");
  }
  nofdb_metadata::NoFDBMetadataCheckpointHeader checkpoint_header;
  Status s = nofdb_metadata::DecodeCheckpointHeader(
      aligned_checkpoint_record.data(), aligned_checkpoint_record.size(),
      _lba_size, &checkpoint_header);
  if (!s.ok()) {
    return s;
  }

  s = Reset();
  if (!s.ok()) {
    return s;
  }

  NOFLOG::NOFCircleLogAsyncAppendPlan plan;
  NOFLOG::NOFLOGStatus plan_status = _log.PrepareAsyncAppendPlan(
      aligned_checkpoint_record.size(), true, &plan);
  if (plan_status != NOFLOG::NOFLOGStatus::Success) {
    return FromStatus(plan_status);
  }
  for (uint32_t i = 0; i < plan.segment_count; ++i) {
    const NOFLOG::NOFCircleLogAsyncAppendSegment& segment = plan.segments[i];
    void* buffer = spdk_dma_zmalloc(segment.size, _lba_size, nullptr);
    if (buffer == nullptr) {
      return Status::IOError("NoFDB initial checkpoint DMA allocation failed");
    }
    std::memcpy(buffer, aligned_checkpoint_record.data() + segment.buffer_offset,
                segment.size);
    s = WriteReplicatedRangeForFreshOpen(segment.lba * _lba_size, buffer,
                                         segment.size);
    spdk_dma_free(buffer);
    if (!s.ok()) {
      return s;
    }
  }
  s = FromStatus(_log.CompleteAsyncAppend(plan));
  if (!s.ok()) {
    return s;
  }

  nofdb_metadata::NoFDBCurrentPointerRecord pointer;
  s = BuildNextPointerForCheckpoint(checkpoint_header.metadata_epoch,
                                    plan.segments[0].lba, plan.data_lbas,
                                    &pointer);
  if (!s.ok()) {
    return s;
  }
  return WriteCurrentPointerForFreshOpen(pointer, 0);
}

Status NoFDBManifest::Reset() {
  current_pointer_ = nofdb_metadata::NoFDBCurrentPointerRecord();
  active_current_slot_ = -1;
  ClearPointerSlots();
  return FromStatus(_log.ResetAll());
}

}  // namespace ROCKSDB_NAMESPACE
