#include "db/nofdb/read/nofdb_foreground_read.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#include <spdk/env.h>

#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/read/nofdb_read_value_io.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "port/port.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint32_t kNoFDBMinReadIOSize = 4096;

bool IsReadInFlight(NoFDBForegroundReadState state) {
  return state == NoFDBForegroundReadState::kValueReadInFlight ||
         state == NoFDBForegroundReadState::kTableReadInFlight;
}

void RemoveActiveTicket(std::vector<NoFDBForegroundReadTicket*>* active,
                        NoFDBForegroundReadTicket* ticket) {
  auto it = std::find(active->begin(), active->end(), ticket);
  if (it != active->end()) {
    active->erase(it);
  }
}

}  // namespace

NoFDBForegroundReadTicket::NoFDBForegroundReadTicket() {
  memtables_.reserve(NoFDBConfig::foreground_max_immutable_memtable_epochs + 1);
  plan_.candidates.reserve(8);
  read_ios_.reserve(4);
}

NoFDBForegroundReadTicket::~NoFDBForegroundReadTicket() {
  DestroyLookupKey();
  if (dma_buffer_ != nullptr) {
    spdk_dma_free(dma_buffer_);
    dma_buffer_ = nullptr;
    dma_capacity_ = 0;
  }
}

LookupKey* NoFDBForegroundReadTicket::lookup_key() {
  return reinterpret_cast<LookupKey*>(&lookup_storage_);
}

const LookupKey* NoFDBForegroundReadTicket::lookup_key() const {
  return reinterpret_cast<const LookupKey*>(&lookup_storage_);
}

void NoFDBForegroundReadTicket::ConstructLookupKey(const Slice& key,
                                              SequenceNumber sequence) {
  DestroyLookupKey();
  new (&lookup_storage_) LookupKey(key, sequence);
  lookup_constructed_ = true;
}

void NoFDBForegroundReadTicket::DestroyLookupKey() {
  if (lookup_constructed_) {
    lookup_key()->~LookupKey();
    lookup_constructed_ = false;
  }
}

Status NoFDBForegroundReadTicket::EnsureDmaBuffer(size_t size, size_t align) {
  if (size == 0) {
    return Status::InvalidArgument("foreground read DMA size is zero");
  }
  if (dma_buffer_ != nullptr && dma_capacity_ >= size) {
    return Status::OK();
  }
  if (dma_buffer_ != nullptr) {
    spdk_dma_free(dma_buffer_);
    dma_buffer_ = nullptr;
    dma_capacity_ = 0;
  }
  dma_buffer_ = spdk_dma_zmalloc(size, align == 0 ? kNoFDBMinReadIOSize : align,
                                 nullptr);
  if (dma_buffer_ == nullptr) {
    return Status::MemoryLimit("foreground read DMA allocation failed");
  }
  dma_capacity_ = size;
  return Status::OK();
}

void NoFDBForegroundReadTicket::ResetForSubmit() {
  DestroyLookupKey();
  state_ = NoFDBForegroundReadState::kSubmitted;
  source_ = NoFDBForegroundReadSource::kNone;
  status_ = Status::OK();
  read_options_ = ReadOptions();
  thread_id_ = 0;
  key_storage_.clear();
  value_ = nullptr;
  memtables_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  table_start_offset_ = 0;
  table_read_size_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  read_ios_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
}

void NoFDBForegroundReadTicket::ResetAfterReap() {
  DestroyLookupKey();
  state_ = NoFDBForegroundReadState::kEmpty;
  source_ = NoFDBForegroundReadSource::kNone;
  status_ = Status::OK();
  read_options_ = ReadOptions();
  thread_id_ = 0;
  key_storage_.clear();
  value_ = nullptr;
  memtables_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  table_start_offset_ = 0;
  table_read_size_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  read_ios_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
}

NoFDBImpl::ForegroundReadThreadState* NoFDBImpl::GetForegroundReadThreadState(
    uint64_t thread_id) {
  if (thread_id >= _nofdb_thread_num ||
      thread_id >= foreground_read_threads_.size()) {
    return nullptr;
  }
  return foreground_read_threads_[thread_id].get();
}

Status NoFDBImpl::ValidateForegroundReadThread(ForegroundReadThreadState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground read thread state");
  }
  const std::thread::id current_thread = std::this_thread::get_id();
  if (!state->owner_thread_set) {
    state->owner_thread = current_thread;
    state->owner_thread_set = true;
    return Status::OK();
  }
  if (state->owner_thread != current_thread) {
    return Status::InvalidArgument(
        "NoFDB foreground read ticket used from a different OS thread");
  }
  return Status::OK();
}

Status NoFDBImpl::PrepareForegroundReadThread(ForegroundReadThreadState* state) {
  Status status = ValidateForegroundReadThread(state);
  if (!status.ok()) {
    return status;
  }
  if (!state->local_io_prepared) {
    if (state->local_read_client.prepare_local_io() != 0) {
      return Status::IOError("NoFDB foreground read prepare_local_io failed");
    }
    state->local_io_prepared = true;
  }
  return Status::OK();
}

void NoFDBImpl::ReleaseForegroundReadRefs(NoFDBForegroundReadTicket* ticket) {
  if (ticket == nullptr || !ticket->refs_held_) {
    return;
  }
  for (NoFDBMemtable* memtable : ticket->memtables_) {
    if (memtable != nullptr) {
      memtable->Unref();
    }
  }
  ticket->memtables_.clear();
  if (ticket->version_ != nullptr) {
    _lock_imm_and_version_ref->lock();
    ticket->version_->Unref();
    _lock_imm_and_version_ref->unlock();
    ticket->version_ = nullptr;
  }
  ticket->refs_held_ = false;
}

void NoFDBImpl::CompleteForegroundReadTicket(NoFDBForegroundReadTicket* ticket,
                                        Status status,
                                        NoFDBForegroundReadSource source) {
  ticket->status_ = status;
  ticket->source_ = source;
  ticket->completed_ = true;
  ticket->state_ = status.ok() || status.IsNotFound()
                       ? NoFDBForegroundReadState::kCompleted
                       : NoFDBForegroundReadState::kFailed;
  foreground_read_completed_.fetch_add(1, std::memory_order_relaxed);
  if (status.IsNotFound()) {
    foreground_read_notfound_.fetch_add(1, std::memory_order_relaxed);
  } else if (!status.ok()) {
    foreground_read_failed_.fetch_add(1, std::memory_order_relaxed);
  }
  switch (source) {
    case NoFDBForegroundReadSource::kMemtable:
      foreground_read_memtable_completed_.fetch_add(1, std::memory_order_relaxed);
      break;
    case NoFDBForegroundReadSource::kCacheValue:
      foreground_read_cache_value_completed_.fetch_add(1, std::memory_order_relaxed);
      break;
    default:
      break;
  }
}

Status NoFDBImpl::SubmitForegroundReadForCandidate(
    ForegroundReadThreadState* state, NoFDBForegroundReadTicket* ticket,
    const NoFDBReadCandidate& candidate) {
  const uint64_t lba_size = nof_initiator_->get_block_size();
  Status status = PrepareForegroundReadThread(state);
  if (!status.ok()) {
    CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kNone);
    return status;
  }

  ticket->read_ios_.clear();
  ticket->value_offset_in_buffer_ = 0;
  ticket->value_length_ = 0;
  ticket->table_start_offset_ = 0;
  ticket->table_read_size_ = 0;

  if (candidate.has_value_location) {
    NoFDBAlignedReadRange range;
    if (!NoFDBPrepareAlignedValueRead(candidate.value_location, lba_size,
                                      kNoFDBMinReadIOSize, &range)) {
      status = Status::Corruption("invalid foreground read value location");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    status = ticket->EnsureDmaBuffer(range.aligned_size, lba_size);
    if (!status.ok()) {
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    ticket->read_ios_.reserve(1);
    ticket->read_ios_.emplace_back();
    NoFDBForegroundReadIO& read = ticket->read_ios_.back();
    read.offset = range.aligned_offset;
    read.size = range.aligned_size;
    read.buffer_offset = 0;
    int rc = state->local_read_client.submit_prepared_local_read(
        &read.op, read.offset, read.size, ticket->dma_buffer_, &read.handle,
        NoFIOEngineSource::User);
    if (rc != 0 && read.handle.impl == nullptr) {
      status = Status::IOError("submit foreground value read I/O failed");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    ticket->value_offset_in_buffer_ = range.value_offset_in_buffer;
    ticket->value_length_ = range.value_length;
    ticket->state_ = NoFDBForegroundReadState::kValueReadInFlight;
    foreground_read_value_io_submitted_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
  }

  if (candidate.meta == nullptr || candidate.meta->LBAInfo.lba_offset_ == 0) {
    ticket->active_candidate_++;
    return AdvanceForegroundReadTicket(state, ticket);
  }

  const uint64_t table_start = candidate.meta->LBAInfo.lba_start_ * lba_size;
  const uint64_t table_size = candidate.meta->LBAInfo.lba_offset_ * lba_size;
  if (table_size == 0 ||
      table_size > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
    status = Status::NotSupported("foreground cold table read size is too large");
    CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
    return status;
  }
  status = ticket->EnsureDmaBuffer(static_cast<size_t>(table_size), lba_size);
  if (!status.ok()) {
    CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
    return status;
  }

  uint32_t max_chunk = nof_initiator_->max_xfer_size();
  if (max_chunk == 0 || max_chunk > table_size) {
    max_chunk = static_cast<uint32_t>(table_size);
  }
  max_chunk = static_cast<uint32_t>((max_chunk / lba_size) * lba_size);
  if (max_chunk == 0) {
    max_chunk = static_cast<uint32_t>(table_size);
  }

  const size_t chunk_count =
      static_cast<size_t>((table_size + max_chunk - 1) / max_chunk);
  ticket->read_ios_.reserve(chunk_count);
  uint64_t submitted = 0;
  for (size_t i = 0; i < chunk_count; ++i) {
    const uint64_t remaining = table_size - submitted;
    const uint32_t chunk_size =
        static_cast<uint32_t>(std::min<uint64_t>(remaining, max_chunk));
    ticket->read_ios_.emplace_back();
    NoFDBForegroundReadIO& read = ticket->read_ios_.back();
    read.offset = table_start + submitted;
    read.size = chunk_size;
    read.buffer_offset = static_cast<size_t>(submitted);
    char* buffer = static_cast<char*>(ticket->dma_buffer_) + read.buffer_offset;
    int rc = state->local_read_client.submit_prepared_local_read(
        &read.op, read.offset, read.size, buffer, &read.handle,
        NoFIOEngineSource::User);
    if (rc != 0 && read.handle.impl == nullptr) {
      status = Status::IOError("submit foreground cold table read failed");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
      return status;
    }
    submitted += chunk_size;
  }
  ticket->table_start_offset_ = table_start;
  ticket->table_read_size_ = static_cast<uint32_t>(table_size);
  ticket->state_ = NoFDBForegroundReadState::kTableReadInFlight;
  foreground_read_cold_table_submitted_.fetch_add(1, std::memory_order_relaxed);
  return Status::OK();
}

Status NoFDBImpl::AdvanceForegroundReadTicket(ForegroundReadThreadState* state,
                                         NoFDBForegroundReadTicket* ticket) {
  while (ticket->active_candidate_ < ticket->plan_.candidates.size()) {
    const NoFDBReadCandidate& candidate =
        ticket->plan_.candidates[ticket->active_candidate_];
    if (candidate.has_value_location) {
      const NoFDBReadValueLocation& location = candidate.value_location;
      if (location.entry_status == EntryStatus::deleted) {
        CompleteForegroundReadTicket(ticket, Status::NotFound("Entry deleted"),
                                NoFDBForegroundReadSource::kCacheValue);
        return Status::OK();
      }
      if (location.entry_status == EntryStatus::notfound) {
        ticket->active_candidate_++;
        continue;
      }
      if (location.has_cached_value) {
        if (ticket->value_ != nullptr) {
          *ticket->value_ = location.cached_value;
        }
        CompleteForegroundReadTicket(ticket, Status::OK(),
                                NoFDBForegroundReadSource::kCacheValue);
        return Status::OK();
      }
      return SubmitForegroundReadForCandidate(state, ticket, candidate);
    }
    return SubmitForegroundReadForCandidate(state, ticket, candidate);
  }

  CompleteForegroundReadTicket(ticket, Status::NotFound("No matching table"),
                          NoFDBForegroundReadSource::kNone);
  return Status::OK();
}

Status NoFDBImpl::DecodeForegroundReadCandidate(NoFDBForegroundReadTicket* ticket) {
  if (ticket->state_ == NoFDBForegroundReadState::kValueReadInFlight) {
    if (ticket->value_ != nullptr) {
      ticket->value_->assign(
          static_cast<char*>(ticket->dma_buffer_) + ticket->value_offset_in_buffer_,
          ticket->value_length_);
    }
    CompleteForegroundReadTicket(ticket, Status::OK(),
                            NoFDBForegroundReadSource::kValueIO);
    return Status::OK();
  }

  if (ticket->state_ != NoFDBForegroundReadState::kTableReadInFlight) {
    return Status::InvalidArgument("foreground read ticket is not in decode state");
  }
  char* data = static_cast<char*>(ticket->dma_buffer_);
  NoFDBSSTableView view;
  Status decode_status = NoFDBSSTableFormat::Decode(
      data, ticket->table_read_size_, &view);
  if (!decode_status.ok()) {
    CompleteForegroundReadTicket(ticket, decode_status,
                            NoFDBForegroundReadSource::kColdTable);
    return decode_status;
  }

  SSTableIndexCompressed index(internal_comparator_.user_comparator(), view,
                               ticket->table_start_offset_,
                               nof_initiator_->get_block_size());
  if (!index.status().ok()) {
    CompleteForegroundReadTicket(ticket, index.status(),
                            NoFDBForegroundReadSource::kColdTable);
    return index.status();
  }

  IndexValueMap location;
  int judge = index.LookupValueLocation(ticket->lookup_key()->internal_key(),
                                        &location);
  if (judge == FIND_VALUE) {
    if (location.offset_value < ticket->table_start_offset_) {
      Status status = Status::Corruption("foreground cold table value offset underflow");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
      return status;
    }
    const uint64_t local_offset = location.offset_value - ticket->table_start_offset_;
    if (local_offset + location.value_length > ticket->table_read_size_) {
      Status status = Status::Corruption("foreground cold table value offset overflow");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
      return status;
    }
    if (ticket->value_ != nullptr) {
      ticket->value_->assign(data + local_offset, location.value_length);
    }
    CompleteForegroundReadTicket(ticket, Status::OK(),
                            NoFDBForegroundReadSource::kColdTable);
    return Status::OK();
  }
  if (judge == DELETED) {
    CompleteForegroundReadTicket(ticket, Status::NotFound("Entry deleted"),
                            NoFDBForegroundReadSource::kColdTable);
    return Status::OK();
  }

  ForegroundReadThreadState* state = GetForegroundReadThreadState(ticket->thread_id_);
  Status status = ValidateForegroundReadThread(state);
  if (!status.ok()) {
    CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kColdTable);
    return status;
  }
  ticket->active_candidate_++;
  return AdvanceForegroundReadTicket(state, ticket);
}

Status NoFDBImpl::SubmitForegroundRead(const ReadOptions& options, const Slice& key,
                                 uint64_t thread_id, std::string* value,
                                 NoFDBForegroundReadTicket* ticket) {
  if (ticket == nullptr || value == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground read ticket/value");
  }
  if (ticket->active_) {
    return Status::Busy("NoFDB foreground read ticket is already active");
  }
  ForegroundReadThreadState* read_state = GetForegroundReadThreadState(thread_id);
  Status status = ValidateForegroundReadThread(read_state);
  if (!status.ok()) {
    return status;
  }

  ticket->ResetForSubmit();
  ticket->active_ = true;
  ticket->read_options_ = options;
  ticket->thread_id_ = thread_id;
  ticket->key_storage_ = key.ToString();
  ticket->value_ = value;
  ticket->value_->clear();
  foreground_read_submitted_.fetch_add(1, std::memory_order_relaxed);

  SequenceNumber sequence = 0;
  status = CaptureOwnerPointReadRefs(thread_id, &ticket->memtables_,
                                     &ticket->version_, &sequence);
  if (!status.ok()) {
    ticket->ResetAfterReap();
    return status;
  }
  ticket->refs_held_ = true;
  ticket->ConstructLookupKey(Slice(ticket->key_storage_), sequence);

  SequenceNumber seq = 0;
  SequenceNumber seq_pot = 0;
  bool found = false;
  std::string tmp;
  Status found_status;
  for (NoFDBMemtable* memtable : ticket->memtables_) {
    Status candidate_status;
    if (memtable->Get(options, *ticket->lookup_key(), &tmp,
                      &candidate_status, &seq_pot)) {
      if (!found || seq_pot > seq) {
        found = true;
        seq = seq_pot;
        found_status = candidate_status;
        *ticket->value_ = tmp;
      }
    }
  }

  if (found) {
    CompleteForegroundReadTicket(ticket,
                            found_status.ok() ? Status::OK() : found_status,
                            NoFDBForegroundReadSource::kMemtable);
    return Status::OK();
  }

  status = ticket->version_->BuildPointReadPlan(options, *ticket->lookup_key(),
                                                &ticket->plan_);
  if (!status.ok()) {
    ReleaseForegroundReadRefs(ticket);
    ticket->ResetAfterReap();
    return status;
  }

  status = AdvanceForegroundReadTicket(read_state, ticket);
  if (!status.ok()) {
    return status;
  }
  if (IsReadInFlight(ticket->state_)) {
    read_state->active.push_back(ticket);
    ticket->in_active_list_ = true;
  }
  return Status::OK();
}

uint32_t NoFDBImpl::PollForegroundRead(uint64_t thread_id, uint32_t budget) {
  ForegroundReadThreadState* read_state = GetForegroundReadThreadState(thread_id);
  if (!ValidateForegroundReadThread(read_state).ok()) {
    return 0;
  }
  uint32_t progressed = 0;
  if (read_state->local_io_prepared) {
    progressed += read_state->local_read_client.poll_local_completions(budget);
  }

  for (NoFDBForegroundReadTicket* ticket : read_state->active) {
    if (ticket == nullptr || ticket->completed_ ||
        !IsReadInFlight(ticket->state_)) {
      continue;
    }
    bool all_done = true;
    bool any_failed = false;
    for (NoFDBForegroundReadIO& read : ticket->read_ios_) {
      if (read.completed) {
        continue;
      }
      NoFIOCompletionStatus completion =
          read_state->local_read_client.check_local_completion(read.handle);
      if (completion == NoFIOCompletionStatus::InProgress) {
        all_done = false;
        continue;
      }
      if (completion != NoFIOCompletionStatus::Succeeded) {
        any_failed = true;
      }
      read_state->local_read_client.reap_prepared_local_io(&read.handle);
      read.completed = true;
    }
    if (!all_done) {
      continue;
    }
    if (any_failed) {
      CompleteForegroundReadTicket(ticket,
                              Status::IOError("foreground read I/O failed"),
                              ticket->state_ ==
                                      NoFDBForegroundReadState::kTableReadInFlight
                                  ? NoFDBForegroundReadSource::kColdTable
                                  : NoFDBForegroundReadSource::kValueIO);
    } else {
      DecodeForegroundReadCandidate(ticket);
    }
    progressed++;
  }
  return progressed;
}

Status NoFDBImpl::CheckForegroundRead(NoFDBForegroundReadTicket* ticket, bool* ready) {
  if (ticket == nullptr || ready == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground read check");
  }
  *ready = ticket->completed_;
  if (!ticket->active_) {
    return Status::InvalidArgument("NoFDB foreground read ticket is not active");
  }
  ForegroundReadThreadState* read_state = GetForegroundReadThreadState(ticket->thread_id_);
  Status status = ValidateForegroundReadThread(read_state);
  if (!status.ok()) {
    return status;
  }
  if (!ticket->completed_) {
    return Status::OK();
  }
  return ticket->status_;
}

Status NoFDBImpl::WaitForegroundRead(NoFDBForegroundReadTicket* ticket) {
  if (ticket == nullptr || !ticket->active_) {
    return Status::InvalidArgument("NoFDB foreground read ticket is not active");
  }
  ForegroundReadThreadState* read_state = GetForegroundReadThreadState(ticket->thread_id_);
  Status status = ValidateForegroundReadThread(read_state);
  if (!status.ok()) {
    return status;
  }
  while (!ticket->completed_) {
    PollForegroundRead(ticket->thread_id_, 0);
    port::AsmVolatilePause();
  }
  return ticket->status_;
}

void NoFDBImpl::ReapForegroundRead(NoFDBForegroundReadTicket* ticket) {
  if (ticket == nullptr || !ticket->active_) {
    return;
  }
  bool ready = false;
  Status status = CheckForegroundRead(ticket, &ready);
  if (!status.ok() && !ready) {
    return;
  }
  if (!ready) {
    return;
  }
  ForegroundReadThreadState* read_state = GetForegroundReadThreadState(ticket->thread_id_);
  if (read_state != nullptr && ticket->in_active_list_) {
    RemoveActiveTicket(&read_state->active, ticket);
  }
  for (NoFDBForegroundReadIO& read : ticket->read_ios_) {
    if (read_state != nullptr && read.handle.impl != nullptr) {
      read_state->local_read_client.reap_prepared_local_io(&read.handle);
    }
  }
  ReleaseForegroundReadRefs(ticket);
  ticket->ResetAfterReap();
}

NoFDBForegroundReadStats NoFDBImpl::GetForegroundReadStats() const {
  NoFDBForegroundReadStats stats;
  stats.submitted = foreground_read_submitted_.load(std::memory_order_relaxed);
  stats.completed = foreground_read_completed_.load(std::memory_order_relaxed);
  stats.memtable_completed =
      foreground_read_memtable_completed_.load(std::memory_order_relaxed);
  stats.cache_value_completed =
      foreground_read_cache_value_completed_.load(std::memory_order_relaxed);
  stats.value_io_submitted =
      foreground_read_value_io_submitted_.load(std::memory_order_relaxed);
  stats.cold_table_submitted =
      foreground_read_cold_table_submitted_.load(std::memory_order_relaxed);
  stats.notfound = foreground_read_notfound_.load(std::memory_order_relaxed);
  stats.failed = foreground_read_failed_.load(std::memory_order_relaxed);
  return stats;
}

}  // namespace ROCKSDB_NAMESPACE
