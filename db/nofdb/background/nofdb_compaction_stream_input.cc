#include "db/nofdb/background/nofdb_compaction_stream_input.h"

#include <limits>

#include "db/nofdb/table/nofdb_sstable_format.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBCompactionStreamInput::Prepare(uint8_t level,
                                           const SSMetaData* meta,
                                           uint64_t lba_size,
                                           uint64_t stream_window_bytes,
                                           uint64_t spill_bytes) {
  if (meta == nullptr) {
    return Status::InvalidArgument("NoFDB compaction stream meta is null");
  }
  if (lba_size == 0 || lba_size > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("NoFDB compaction stream LBA size invalid");
  }
  if (stream_window_bytes == 0 ||
      stream_window_bytes > std::numeric_limits<uint32_t>::max() ||
      stream_window_bytes % lba_size != 0) {
    return Status::InvalidArgument(
        "NoFDB compaction stream window must be aligned");
  }
  if (spill_bytes == 0) {
    return Status::InvalidArgument("NoFDB compaction stream spill is empty");
  }
  if (meta->LBAInfo.lba_count_ == 0) {
    return Status::InvalidArgument("NoFDB compaction stream table is empty");
  }
  const uint64_t table_blocks =
      meta->LBAInfo.lba_offset_ != 0 ? meta->LBAInfo.lba_offset_
                                     : meta->LBAInfo.lba_count_;
  if (table_blocks == 0 || table_blocks > meta->LBAInfo.lba_count_) {
    return Status::InvalidArgument(
        "NoFDB compaction stream table length is invalid");
  }
  if (meta->LBAInfo.lba_start_ >
          std::numeric_limits<uint64_t>::max() / lba_size ||
      table_blocks > std::numeric_limits<uint64_t>::max() / lba_size) {
    return Status::InvalidArgument("NoFDB compaction stream table overflow");
  }

  level_ = level;
  meta_ = meta;
  lba_size_ = lba_size;
  table_base_byte_ = meta->LBAInfo.lba_start_ * lba_size_;
  table_aligned_bytes_ = table_blocks * lba_size_;
  stream_window_bytes_ = stream_window_bytes;
  spill_bytes_ = spill_bytes;
  footer_ = NoFDBSSTableFooter();
  current_ = NoFDBSSTableStreamEntry();
  next_window_to_submit_ = 0;
  active_body_offset_ = 0;
  active_valid_body_bytes_ = 0;
  prefetch_body_offset_ = 0;
  prefetch_valid_body_bytes_ = 0;
  error_ = Status::OK();
  phase_ = Phase::kIdle;
  return Status::OK();
}

Status NoFDBCompactionStreamInput::Start(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction stream I/O is null");
  }
  if (phase_ != Phase::kIdle) {
    return Status::InvalidArgument("NoFDB compaction stream already started");
  }
  return SubmitFooterRead(io);
}

Status NoFDBCompactionStreamInput::Advance(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction stream I/O is null");
  }
  if (phase_ == Phase::kIdle || phase_ == Phase::kReady ||
      phase_ == Phase::kExhausted || phase_ == Phase::kFailed) {
    return Status::OK();
  }

  io->Poll(0);
  if (phase_ == Phase::kFooterSubmitted) {
    bool completed = false;
    Status s = CompleteFooterRead(io, &completed);
    if (!s.ok() || !completed) {
      return s;
    }
  }
  return DecodeUntilBlocked(io);
}

Status NoFDBCompactionStreamInput::Next(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction stream I/O is null");
  }
  if (phase_ != Phase::kReady) {
    return Status::Busy("NoFDB compaction stream input is not ready");
  }
  phase_ = Phase::kDecoding;
  return DecodeUntilBlocked(io);
}

Status NoFDBCompactionStreamInput::Reset(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction stream I/O is null");
  }
  Status s = ReleaseHandle(io, &footer_handle_, &footer_in_flight_);
  if (!s.ok()) {
    return s;
  }
  bool active_in_flight = false;
  s = ReleaseHandle(io, &active_handle_, &active_in_flight);
  if (!s.ok()) {
    return s;
  }
  s = ReleaseHandle(io, &prefetch_handle_, &prefetch_in_flight_);
  if (!s.ok()) {
    return s;
  }
  decoder_.ClearWindow();
  phase_ = Phase::kIdle;
  error_ = Status::OK();
  return Status::OK();
}

NoFDBCompactionStreamInputStatus NoFDBCompactionStreamInput::status() const {
  switch (phase_) {
    case Phase::kIdle:
      return NoFDBCompactionStreamInputStatus::kIdle;
    case Phase::kReady:
      return NoFDBCompactionStreamInputStatus::kReady;
    case Phase::kExhausted:
      return NoFDBCompactionStreamInputStatus::kExhausted;
    case Phase::kFailed:
      return NoFDBCompactionStreamInputStatus::kFailed;
    case Phase::kFooterSubmitted:
    case Phase::kNeedWindow:
    case Phase::kWindowSubmitted:
    case Phase::kDecoding:
    default:
      return NoFDBCompactionStreamInputStatus::kNeedInput;
  }
}

Status NoFDBCompactionStreamInput::SubmitFooterRead(NoFDBBackgroundIO* io) {
  if (table_aligned_bytes_ < lba_size_) {
    return Status::Corruption("NoFDB compaction stream table too small");
  }
  Status s = io->AllocateReadWindowIO(lba_size_, &footer_handle_);
  if (!s.ok()) {
    return s;
  }
  const uint64_t footer_offset =
      table_base_byte_ + table_aligned_bytes_ - lba_size_;
  s = io->SubmitRead(footer_handle_, footer_offset,
                     static_cast<uint32_t>(lba_size_),
                     NoFIOEngineSource::Compaction);
  if (!s.ok()) {
    bool in_flight = false;
    Status release_status = ReleaseHandle(io, &footer_handle_, &in_flight);
    (void)release_status;
    return s;
  }
  footer_in_flight_ = true;
  phase_ = Phase::kFooterSubmitted;
  return Status::OK();
}

Status NoFDBCompactionStreamInput::CompleteFooterRead(NoFDBBackgroundIO* io,
                                                      bool* completed) {
  if (completed == nullptr) {
    return Status::InvalidArgument("NoFDB compaction footer output is null");
  }
  *completed = false;
  if (footer_handle_ == nullptr || !footer_in_flight_) {
    return Status::InvalidArgument("NoFDB compaction footer read not active");
  }

  NoFIOCompletionStatus completion_status = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(footer_handle_, &completion_status);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  if (completion_status == NoFIOCompletionStatus::InProgress) {
    return Status::OK();
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(footer_handle_, &result);
  footer_in_flight_ = false;
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  s = NoFDBSSTableFooterCodec::DecodeFromTailBlock(
      static_cast<const char*>(footer_handle_->buffer()), lba_size_,
      table_aligned_bytes_, &footer_);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  s = io->ReleaseIO(footer_handle_);
  footer_handle_ = nullptr;
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  s = decoder_.Reset(footer_, spill_bytes_);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  next_window_to_submit_ = 0;
  phase_ = Phase::kNeedWindow;
  *completed = true;
  return Status::OK();
}

Status NoFDBCompactionStreamInput::SubmitPrefetchWindow(
    NoFDBBackgroundIO* io) {
  if (prefetch_handle_ != nullptr) {
    if (phase_ == Phase::kNeedWindow) {
      phase_ = Phase::kWindowSubmitted;
    }
    return Status::OK();
  }
  if (next_window_to_submit_ >= footer_.body_size) {
    return Status::OK();
  }

  uint64_t valid_body_bytes = 0;
  const uint32_t read_len =
      ComputeWindowReadLength(next_window_to_submit_, &valid_body_bytes);
  if (read_len == 0 || valid_body_bytes == 0) {
    return Status::Corruption("NoFDB compaction stream window is invalid");
  }

  Status s = io->AllocateReadWindowIO(read_len, &prefetch_handle_);
  if (!s.ok()) {
    return s;
  }
  const uint64_t body_offset = next_window_to_submit_;
  s = io->SubmitRead(prefetch_handle_, table_base_byte_ + body_offset,
                     read_len, NoFIOEngineSource::Compaction);
  if (!s.ok()) {
    bool in_flight = false;
    Status release_status = ReleaseHandle(io, &prefetch_handle_, &in_flight);
    (void)release_status;
    return s;
  }
  prefetch_in_flight_ = true;
  prefetch_body_offset_ = body_offset;
  prefetch_valid_body_bytes_ = valid_body_bytes;
  next_window_to_submit_ += valid_body_bytes;
  if (phase_ == Phase::kNeedWindow) {
    phase_ = Phase::kWindowSubmitted;
  }
  return Status::OK();
}

Status NoFDBCompactionStreamInput::CompletePrefetchWindow(
    NoFDBBackgroundIO* io, bool* completed) {
  if (completed == nullptr) {
    return Status::InvalidArgument("NoFDB compaction window output is null");
  }
  *completed = false;
  if (prefetch_handle_ == nullptr) {
    return Status::OK();
  }
  if (!prefetch_in_flight_) {
    *completed = true;
    return Status::OK();
  }

  NoFIOCompletionStatus completion_status = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(prefetch_handle_, &completion_status);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  if (completion_status == NoFIOCompletionStatus::InProgress) {
    return Status::OK();
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(prefetch_handle_, &result);
  prefetch_in_flight_ = false;
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  *completed = true;
  return Status::OK();
}

Status NoFDBCompactionStreamInput::ActivatePrefetchWindow(
    NoFDBBackgroundIO* io) {
  if (prefetch_handle_ == nullptr || prefetch_in_flight_) {
    return Status::Busy("NoFDB compaction stream window is not ready");
  }
  bool active_in_flight = false;
  Status s = ReleaseHandle(io, &active_handle_, &active_in_flight);
  if (!s.ok()) {
    return s;
  }

  active_handle_ = prefetch_handle_;
  active_body_offset_ = prefetch_body_offset_;
  active_valid_body_bytes_ = prefetch_valid_body_bytes_;
  prefetch_handle_ = nullptr;
  prefetch_body_offset_ = 0;
  prefetch_valid_body_bytes_ = 0;

  s = decoder_.SetWindow(active_body_offset_,
                         static_cast<const char*>(active_handle_->buffer()),
                         active_valid_body_bytes_);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  phase_ = Phase::kDecoding;

  if (next_window_to_submit_ < footer_.body_size) {
    s = SubmitPrefetchWindow(io);
    if (!s.ok()) {
      return s;
    }
  }
  return Status::OK();
}

Status NoFDBCompactionStreamInput::DecodeUntilBlocked(NoFDBBackgroundIO* io) {
  while (phase_ == Phase::kNeedWindow || phase_ == Phase::kWindowSubmitted ||
         phase_ == Phase::kDecoding) {
    if (phase_ == Phase::kNeedWindow) {
      if (next_window_to_submit_ >= footer_.body_size &&
          prefetch_handle_ == nullptr) {
        phase_ = Phase::kExhausted;
        return Status::OK();
      }
      Status s = SubmitPrefetchWindow(io);
      if (!s.ok()) {
        return s;
      }
      if (phase_ == Phase::kNeedWindow) {
        return Status::OK();
      }
    }

    if (phase_ == Phase::kWindowSubmitted) {
      bool completed = false;
      Status s = CompletePrefetchWindow(io, &completed);
      if (!s.ok() || !completed) {
        return s;
      }
      s = ActivatePrefetchWindow(io);
      if (!s.ok()) {
        return s;
      }
    }

    if (phase_ == Phase::kDecoding) {
      Status decode_error;
      const NoFDBSSTableStreamDecodeStatus decode_status =
          decoder_.Next(&current_, &decode_error);
      switch (decode_status) {
        case NoFDBSSTableStreamDecodeStatus::kReady:
          phase_ = Phase::kReady;
          return Status::OK();
        case NoFDBSSTableStreamDecodeStatus::kExhausted: {
          bool active_in_flight = false;
          Status s = ReleaseHandle(io, &active_handle_, &active_in_flight);
          if (!s.ok()) {
            return s;
          }
          phase_ = Phase::kExhausted;
          return Status::OK();
        }
        case NoFDBSSTableStreamDecodeStatus::kNeedMoreInput: {
          bool active_in_flight = false;
          Status s = ReleaseHandle(io, &active_handle_, &active_in_flight);
          if (!s.ok()) {
            return s;
          }
          decoder_.ClearWindow();
          phase_ = Phase::kNeedWindow;
          break;
        }
        case NoFDBSSTableStreamDecodeStatus::kError:
        default:
          Fail(decode_error);
          return decode_error;
      }
    }
  }
  return Status::OK();
}

Status NoFDBCompactionStreamInput::ReleaseHandle(
    NoFDBBackgroundIO* io, NoFDBBackgroundIOHandle** handle, bool* in_flight) {
  if (handle == nullptr || *handle == nullptr) {
    return Status::OK();
  }
  if (in_flight != nullptr && *in_flight) {
    NoFIOCompletionStatus completion_status = NoFIOCompletionStatus::Invalid;
    Status s = io->CheckDone(*handle, &completion_status);
    if (!s.ok()) {
      return s;
    }
    if (completion_status == NoFIOCompletionStatus::InProgress) {
      return Status::Busy("NoFDB compaction stream I/O is in flight");
    }
    NoFIOResult result = NoFOpAck::Failed;
    s = io->Reap(*handle, &result);
    if (!s.ok()) {
      return s;
    }
    *in_flight = false;
  }
  Status s = io->ReleaseIO(*handle);
  if (!s.ok()) {
    return s;
  }
  *handle = nullptr;
  return Status::OK();
}

uint32_t NoFDBCompactionStreamInput::ComputeWindowReadLength(
    uint64_t body_offset, uint64_t* valid_body_bytes) const {
  if (valid_body_bytes == nullptr || body_offset >= footer_.body_size) {
    return 0;
  }
  const uint64_t logical_body_remaining = footer_.body_size - body_offset;
  *valid_body_bytes =
      logical_body_remaining < stream_window_bytes_ ? logical_body_remaining
                                                    : stream_window_bytes_;
  const uint64_t aligned_bytes = AlignUp(*valid_body_bytes);
  const uint64_t table_remaining = table_aligned_bytes_ - body_offset;
  const uint64_t read_len =
      aligned_bytes < table_remaining ? aligned_bytes : table_remaining;
  if (read_len == 0 || read_len > std::numeric_limits<uint32_t>::max()) {
    return 0;
  }
  return static_cast<uint32_t>(read_len);
}

uint64_t NoFDBCompactionStreamInput::AlignUp(uint64_t value) const {
  const uint64_t rem = value % lba_size_;
  if (rem == 0) {
    return value;
  }
  return value + lba_size_ - rem;
}

void NoFDBCompactionStreamInput::Fail(const Status& s) {
  error_ = s.ok() ? Status::Corruption("NoFDB compaction stream failed") : s;
  phase_ = Phase::kFailed;
}

}  // namespace ROCKSDB_NAMESPACE
