#include "db/nofdb/read/nofdb_async_read.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#include <spdk/env.h>

#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/read/nofdb_read_value_io.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "port/port.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint32_t kNoFDBMinAsyncReadSize = 4096;

bool IsReadInFlight(NoFDBAsyncReadState state) {
  return state == NoFDBAsyncReadState::kValueReadInFlight ||
         state == NoFDBAsyncReadState::kTableReadInFlight;
}

void RemoveActiveTicket(std::vector<NoFDBAsyncReadTicket*>* active,
                        NoFDBAsyncReadTicket* ticket) {
  auto it = std::find(active->begin(), active->end(), ticket);
  if (it != active->end()) {
    active->erase(it);
  }
}

}  // namespace

NoFDBAsyncReadTicket::NoFDBAsyncReadTicket() {
  mem_.fill(nullptr);
  imm_.fill(nullptr);
  plan_.candidates.reserve(8);
  lower_reads_.reserve(4);
}

NoFDBAsyncReadTicket::~NoFDBAsyncReadTicket() {
  DestroyLookupKey();
  if (dma_buffer_ != nullptr) {
    spdk_dma_free(dma_buffer_);
    dma_buffer_ = nullptr;
    dma_capacity_ = 0;
  }
}

LookupKey* NoFDBAsyncReadTicket::lookup_key() {
  return reinterpret_cast<LookupKey*>(&lookup_storage_);
}

const LookupKey* NoFDBAsyncReadTicket::lookup_key() const {
  return reinterpret_cast<const LookupKey*>(&lookup_storage_);
}

void NoFDBAsyncReadTicket::ConstructLookupKey(const Slice& key,
                                              SequenceNumber sequence) {
  DestroyLookupKey();
  new (&lookup_storage_) LookupKey(key, sequence);
  lookup_constructed_ = true;
}

void NoFDBAsyncReadTicket::DestroyLookupKey() {
  if (lookup_constructed_) {
    lookup_key()->~LookupKey();
    lookup_constructed_ = false;
  }
}

Status NoFDBAsyncReadTicket::EnsureDmaBuffer(size_t size, size_t align) {
  if (size == 0) {
    return Status::InvalidArgument("async read DMA size is zero");
  }
  if (dma_buffer_ != nullptr && dma_capacity_ >= size) {
    return Status::OK();
  }
  if (dma_buffer_ != nullptr) {
    spdk_dma_free(dma_buffer_);
    dma_buffer_ = nullptr;
    dma_capacity_ = 0;
  }
  dma_buffer_ = spdk_dma_zmalloc(size, align == 0 ? kNoFDBMinAsyncReadSize : align,
                                 nullptr);
  if (dma_buffer_ == nullptr) {
    return Status::MemoryLimit("async read DMA allocation failed");
  }
  dma_capacity_ = size;
  return Status::OK();
}

void NoFDBAsyncReadTicket::ResetForSubmit() {
  DestroyLookupKey();
  state_ = NoFDBAsyncReadState::kSubmitted;
  source_ = NoFDBAsyncReadSource::kNone;
  status_ = Status::OK();
  read_options_ = ReadOptions();
  thread_id_ = 0;
  key_storage_.clear();
  value_ = nullptr;
  mem_.fill(nullptr);
  imm_.fill(nullptr);
  sealed_imm_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  table_start_offset_ = 0;
  table_read_size_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  lower_reads_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
}

void NoFDBAsyncReadTicket::ResetAfterReap() {
  DestroyLookupKey();
  state_ = NoFDBAsyncReadState::kEmpty;
  source_ = NoFDBAsyncReadSource::kNone;
  status_ = Status::OK();
  read_options_ = ReadOptions();
  thread_id_ = 0;
  key_storage_.clear();
  value_ = nullptr;
  mem_.fill(nullptr);
  imm_.fill(nullptr);
  sealed_imm_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  table_start_offset_ = 0;
  table_read_size_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  lower_reads_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
}

NoFDBImpl::AsyncReadThreadState* NoFDBImpl::GetAsyncReadThreadState(
    uint64_t thread_id) {
  if (thread_id >= _nofdb_thread_num) {
    return nullptr;
  }
  if (async_read_threads_.size() <= thread_id || !async_read_threads_[thread_id]) {
    std::lock_guard<std::mutex> guard(async_read_mu_);
    if (async_read_threads_.size() <= thread_id) {
      async_read_threads_.resize(thread_id + 1);
    }
    if (!async_read_threads_[thread_id]) {
      async_read_threads_[thread_id].reset(new AsyncReadThreadState(whoami_));
    }
  }
  return async_read_threads_[thread_id].get();
}

Status NoFDBImpl::ValidateAsyncReadThread(AsyncReadThreadState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async read thread state");
  }
  const std::thread::id current_thread = std::this_thread::get_id();
  if (!state->owner_thread_set) {
    state->owner_thread = current_thread;
    state->owner_thread_set = true;
    return Status::OK();
  }
  if (state->owner_thread != current_thread) {
    return Status::InvalidArgument(
        "NoFDB async read ticket used from a different OS thread");
  }
  return Status::OK();
}

Status NoFDBImpl::PrepareAsyncReadThread(AsyncReadThreadState* state) {
  Status status = ValidateAsyncReadThread(state);
  if (!status.ok()) {
    return status;
  }
  if (!state->local_io_prepared) {
    if (state->local_read_client.prepare_local_io() != 0) {
      return Status::IOError("NoFDB async read prepare_local_io failed");
    }
    state->local_io_prepared = true;
  }
  return Status::OK();
}

void NoFDBImpl::ReleaseAsyncReadRefs(NoFDBAsyncReadTicket* ticket) {
  if (ticket == nullptr || !ticket->refs_held_) {
    return;
  }
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; ++i) {
    if (ticket->mem_[i] != nullptr) {
      ticket->mem_[i]->Unref();
      ticket->mem_[i] = nullptr;
    }
    if (ticket->imm_[i] != nullptr) {
      ticket->imm_[i]->Unref();
      ticket->imm_[i] = nullptr;
    }
  }
  for (NoFDBMemtable* memtable : ticket->sealed_imm_) {
    if (memtable != nullptr) {
      memtable->Unref();
    }
  }
  ticket->sealed_imm_.clear();
  if (ticket->version_ != nullptr) {
    _lock_imm_and_version_ref->lock();
    ticket->version_->Unref();
    _lock_imm_and_version_ref->unlock();
    ticket->version_ = nullptr;
  }
  ticket->refs_held_ = false;
}

void NoFDBImpl::CompleteAsyncReadTicket(NoFDBAsyncReadTicket* ticket,
                                        Status status,
                                        NoFDBAsyncReadSource source) {
  ticket->status_ = status;
  ticket->source_ = source;
  ticket->completed_ = true;
  ticket->state_ = status.ok() || status.IsNotFound()
                       ? NoFDBAsyncReadState::kCompleted
                       : NoFDBAsyncReadState::kFailed;
  async_read_completed_.fetch_add(1, std::memory_order_relaxed);
  if (status.IsNotFound()) {
    async_read_notfound_.fetch_add(1, std::memory_order_relaxed);
  } else if (!status.ok()) {
    async_read_failed_.fetch_add(1, std::memory_order_relaxed);
  }
  switch (source) {
    case NoFDBAsyncReadSource::kMemtable:
      async_read_memtable_completed_.fetch_add(1, std::memory_order_relaxed);
      break;
    case NoFDBAsyncReadSource::kCacheValue:
    case NoFDBAsyncReadSource::kHotpoint:
      async_read_cache_value_completed_.fetch_add(1, std::memory_order_relaxed);
      break;
    default:
      break;
  }
}

Status NoFDBImpl::SubmitAsyncReadForCandidate(
    AsyncReadThreadState* state, NoFDBAsyncReadTicket* ticket,
    const NoFDBReadCandidate& candidate) {
  const uint64_t lba_size = nof_initiator_->get_block_size();
  Status status = PrepareAsyncReadThread(state);
  if (!status.ok()) {
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kNone);
    return status;
  }

  ticket->lower_reads_.clear();
  ticket->value_offset_in_buffer_ = 0;
  ticket->value_length_ = 0;
  ticket->table_start_offset_ = 0;
  ticket->table_read_size_ = 0;

  if (candidate.has_value_location) {
    NoFDBAlignedReadRange range;
    if (!NoFDBPrepareAlignedValueRead(candidate.value_location, lba_size,
                                      kNoFDBMinAsyncReadSize, &range)) {
      status = Status::Corruption("invalid async read value location");
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kLowerValue);
      return status;
    }
    status = ticket->EnsureDmaBuffer(range.aligned_size, lba_size);
    if (!status.ok()) {
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kLowerValue);
      return status;
    }
    ticket->lower_reads_.reserve(1);
    ticket->lower_reads_.emplace_back();
    NoFDBAsyncLowerRead& read = ticket->lower_reads_.back();
    read.offset = range.aligned_offset;
    read.size = range.aligned_size;
    read.buffer_offset = 0;
    int rc = state->local_read_client.submit_prepared_local_read(
        &read.op, read.offset, read.size, ticket->dma_buffer_, &read.handle);
    if (rc != 0 && read.handle.impl == nullptr) {
      status = Status::IOError("submit async lower value read failed");
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kLowerValue);
      return status;
    }
    ticket->value_offset_in_buffer_ = range.value_offset_in_buffer;
    ticket->value_length_ = range.value_length;
    ticket->state_ = NoFDBAsyncReadState::kValueReadInFlight;
    async_read_lower_value_submitted_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
  }

  if (candidate.meta == nullptr || candidate.meta->LBAInfo.lba_offset_ == 0) {
    ticket->active_candidate_++;
    return AdvanceAsyncReadTicket(state, ticket);
  }

  const uint64_t table_start = candidate.meta->LBAInfo.lba_start_ * lba_size;
  const uint64_t table_size = candidate.meta->LBAInfo.lba_offset_ * lba_size;
  if (table_size == 0 ||
      table_size > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
    status = Status::NotSupported("async cold table read size is too large");
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
    return status;
  }
  status = ticket->EnsureDmaBuffer(static_cast<size_t>(table_size), lba_size);
  if (!status.ok()) {
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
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
  ticket->lower_reads_.reserve(chunk_count);
  uint64_t submitted = 0;
  for (size_t i = 0; i < chunk_count; ++i) {
    const uint64_t remaining = table_size - submitted;
    const uint32_t chunk_size =
        static_cast<uint32_t>(std::min<uint64_t>(remaining, max_chunk));
    ticket->lower_reads_.emplace_back();
    NoFDBAsyncLowerRead& read = ticket->lower_reads_.back();
    read.offset = table_start + submitted;
    read.size = chunk_size;
    read.buffer_offset = static_cast<size_t>(submitted);
    char* buffer = static_cast<char*>(ticket->dma_buffer_) + read.buffer_offset;
    int rc = state->local_read_client.submit_prepared_local_read(
        &read.op, read.offset, read.size, buffer, &read.handle);
    if (rc != 0 && read.handle.impl == nullptr) {
      status = Status::IOError("submit async cold table read failed");
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
      return status;
    }
    submitted += chunk_size;
  }
  ticket->table_start_offset_ = table_start;
  ticket->table_read_size_ = static_cast<uint32_t>(table_size);
  ticket->state_ = NoFDBAsyncReadState::kTableReadInFlight;
  async_read_cold_table_submitted_.fetch_add(1, std::memory_order_relaxed);
  return Status::OK();
}

Status NoFDBImpl::AdvanceAsyncReadTicket(AsyncReadThreadState* state,
                                         NoFDBAsyncReadTicket* ticket) {
  while (ticket->active_candidate_ < ticket->plan_.candidates.size()) {
    const NoFDBReadCandidate& candidate =
        ticket->plan_.candidates[ticket->active_candidate_];
    if (candidate.has_value_location) {
      const NoFDBReadValueLocation& location = candidate.value_location;
      if (location.entry_status == EntryStatus::deleted) {
        CompleteAsyncReadTicket(ticket, Status::NotFound("Entry deleted"),
                                NoFDBAsyncReadSource::kCacheValue);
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
        CompleteAsyncReadTicket(ticket, Status::OK(),
                                NoFDBAsyncReadSource::kCacheValue);
        return Status::OK();
      }
      return SubmitAsyncReadForCandidate(state, ticket, candidate);
    }
    return SubmitAsyncReadForCandidate(state, ticket, candidate);
  }

  CompleteAsyncReadTicket(ticket, Status::NotFound("No matching table"),
                          NoFDBAsyncReadSource::kNone);
  return Status::OK();
}

Status NoFDBImpl::DecodeAsyncReadCandidate(NoFDBAsyncReadTicket* ticket) {
  if (ticket->state_ == NoFDBAsyncReadState::kValueReadInFlight) {
    if (ticket->value_ != nullptr) {
      ticket->value_->assign(
          static_cast<char*>(ticket->dma_buffer_) + ticket->value_offset_in_buffer_,
          ticket->value_length_);
    }
    CompleteAsyncReadTicket(ticket, Status::OK(),
                            NoFDBAsyncReadSource::kLowerValue);
    return Status::OK();
  }

  if (ticket->state_ != NoFDBAsyncReadState::kTableReadInFlight) {
    return Status::InvalidArgument("async read ticket is not in decode state");
  }
  if (!NoFDBConfig::use_sstable_encoding) {
    Status status =
        Status::NotSupported("async cold table read requires encoded SSTable");
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
    return status;
  }
  if (ticket->table_read_size_ < sizeof(uint64_t) * 2) {
    Status status = Status::Corruption("async cold table read header too small");
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
    return status;
  }

  char* data = static_cast<char*>(ticket->dma_buffer_);
  uint64_t size = DecodeFixed64(data);
  uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
  if (size == 0 || count == 0 || size > ticket->table_read_size_) {
    Status status = Status::Corruption("async cold table read corrupt header");
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
    return status;
  }

  SSTableIndexCompressed index(internal_comparator_.user_comparator(), data,
                               size, count, ticket->table_start_offset_,
                               nof_initiator_->get_block_size(), false);
  if (!index.status().ok()) {
    CompleteAsyncReadTicket(ticket, index.status(),
                            NoFDBAsyncReadSource::kColdTable);
    return index.status();
  }

  IndexValueMap location;
  int judge = index.LookupValueLocation(ticket->lookup_key()->internal_key(),
                                        &location);
  if (judge == FIND_VALUE) {
    if (location.offset_value < ticket->table_start_offset_) {
      Status status = Status::Corruption("async cold table value offset underflow");
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
      return status;
    }
    const uint64_t local_offset = location.offset_value - ticket->table_start_offset_;
    if (local_offset + location.value_length > ticket->table_read_size_) {
      Status status = Status::Corruption("async cold table value offset overflow");
      CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
      return status;
    }
    if (ticket->value_ != nullptr) {
      ticket->value_->assign(data + local_offset, location.value_length);
    }
    CompleteAsyncReadTicket(ticket, Status::OK(),
                            NoFDBAsyncReadSource::kColdTable);
    return Status::OK();
  }
  if (judge == DELETED) {
    CompleteAsyncReadTicket(ticket, Status::NotFound("Entry deleted"),
                            NoFDBAsyncReadSource::kColdTable);
    return Status::OK();
  }

  AsyncReadThreadState* state = GetAsyncReadThreadState(ticket->thread_id_);
  Status status = ValidateAsyncReadThread(state);
  if (!status.ok()) {
    CompleteAsyncReadTicket(ticket, status, NoFDBAsyncReadSource::kColdTable);
    return status;
  }
  ticket->active_candidate_++;
  return AdvanceAsyncReadTicket(state, ticket);
}

Status NoFDBImpl::SubmitAsyncGet(const ReadOptions& options, const Slice& key,
                                 uint64_t thread_id, std::string* value,
                                 NoFDBAsyncReadTicket* ticket) {
  if (ticket == nullptr || value == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async read ticket/value");
  }
  if (ticket->active_) {
    return Status::Busy("NoFDB async read ticket is already active");
  }
  AsyncReadThreadState* async_state = GetAsyncReadThreadState(thread_id);
  Status status = ValidateAsyncReadThread(async_state);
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
  async_read_submitted_.fetch_add(1, std::memory_order_relaxed);

  if (NoFDBConfig::use_hotpoint_cache && _hotpoint_cache != nullptr) {
    int ret = _hotpoint_cache->Get(ticket->key_storage_, *ticket->value_);
    if (ret == HOTPOINT_FIND_VALUE) {
      CompleteAsyncReadTicket(ticket, Status::OK(),
                              NoFDBAsyncReadSource::kHotpoint);
      return Status::OK();
    }
    if (ret == HOTPOINT_DELETED) {
      ticket->value_->clear();
      CompleteAsyncReadTicket(ticket, Status::NotFound("Entry deleted"),
                              NoFDBAsyncReadSource::kHotpoint);
      return Status::OK();
    }
  }

  SequenceNumber sequence = 0;
  _lock_imm_and_version_ref->lock();
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; ++i) {
    ticket->mem_[i] = mem_[i];
    ticket->imm_[i] = imm_[i];
    ticket->mem_[i]->Ref();
    if (ticket->imm_[i] != nullptr) {
      ticket->imm_[i]->Ref();
    }
    for (const auto& epoch : sealed_mem_epochs_[i]) {
      if (epoch.memtable != nullptr && epoch.memtable != ticket->imm_[i]) {
        epoch.memtable->Ref();
        ticket->sealed_imm_.push_back(epoch.memtable);
      }
    }
  }
  ticket->version_ = versions_->current();
  ticket->version_->Ref();
  sequence = versions_->LastSequence();
  ticket->refs_held_ = true;
  ticket->ConstructLookupKey(Slice(ticket->key_storage_), sequence);
  _lock_imm_and_version_ref->unlock();

  SequenceNumber seq = 0;
  SequenceNumber seq_pot = 0;
  bool found = false;
  std::string tmp;
  Status found_status;
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; ++i) {
    Status candidate_status;
    if (ticket->mem_[i]->Get(options, *ticket->lookup_key(), &tmp,
                             &candidate_status, &seq_pot)) {
      if (!found || seq_pot > seq) {
        found = true;
        seq = seq_pot;
        found_status = candidate_status;
        *ticket->value_ = tmp;
      }
    } else if (ticket->imm_[i] != nullptr &&
               ticket->imm_[i]->Get(options, *ticket->lookup_key(), &tmp,
                                    &candidate_status, &seq_pot)) {
      if (!found || seq_pot > seq) {
        found = true;
        seq = seq_pot;
        found_status = candidate_status;
        *ticket->value_ = tmp;
      }
    }
  }
  for (NoFDBMemtable* memtable : ticket->sealed_imm_) {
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
    CompleteAsyncReadTicket(ticket,
                            found_status.ok() ? Status::OK() : found_status,
                            NoFDBAsyncReadSource::kMemtable);
    return Status::OK();
  }

  status = ticket->version_->BuildPointReadPlan(options, *ticket->lookup_key(),
                                                &ticket->plan_);
  if (!status.ok()) {
    ReleaseAsyncReadRefs(ticket);
    ticket->ResetAfterReap();
    return status;
  }

  status = AdvanceAsyncReadTicket(async_state, ticket);
  if (!status.ok()) {
    return status;
  }
  if (IsReadInFlight(ticket->state_)) {
    async_state->active.push_back(ticket);
    ticket->in_active_list_ = true;
  }
  return Status::OK();
}

uint32_t NoFDBImpl::PollAsyncRead(uint64_t thread_id, uint32_t budget) {
  AsyncReadThreadState* async_state = GetAsyncReadThreadState(thread_id);
  if (!ValidateAsyncReadThread(async_state).ok()) {
    return 0;
  }
  uint32_t progressed = 0;
  if (async_state->local_io_prepared) {
    progressed += async_state->local_read_client.poll_local_completions(budget);
  }

  for (NoFDBAsyncReadTicket* ticket : async_state->active) {
    if (ticket == nullptr || ticket->completed_ ||
        !IsReadInFlight(ticket->state_)) {
      continue;
    }
    bool all_done = true;
    bool any_failed = false;
    for (NoFDBAsyncLowerRead& read : ticket->lower_reads_) {
      if (read.completed) {
        continue;
      }
      NoFIOCompletionStatus completion =
          async_state->local_read_client.check_local_completion(read.handle);
      if (completion == NoFIOCompletionStatus::InProgress) {
        all_done = false;
        continue;
      }
      if (completion != NoFIOCompletionStatus::Succeeded) {
        any_failed = true;
      }
      async_state->local_read_client.reap_prepared_local_io(&read.handle);
      read.completed = true;
    }
    if (!all_done) {
      continue;
    }
    if (any_failed) {
      CompleteAsyncReadTicket(ticket, Status::IOError("async lower read failed"),
                              ticket->state_ ==
                                      NoFDBAsyncReadState::kTableReadInFlight
                                  ? NoFDBAsyncReadSource::kColdTable
                                  : NoFDBAsyncReadSource::kLowerValue);
    } else {
      DecodeAsyncReadCandidate(ticket);
    }
    progressed++;
  }
  return progressed;
}

Status NoFDBImpl::CheckAsyncRead(NoFDBAsyncReadTicket* ticket, bool* ready) {
  if (ticket == nullptr || ready == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async read check");
  }
  *ready = ticket->completed_;
  if (!ticket->active_) {
    return Status::InvalidArgument("NoFDB async read ticket is not active");
  }
  AsyncReadThreadState* async_state = GetAsyncReadThreadState(ticket->thread_id_);
  Status status = ValidateAsyncReadThread(async_state);
  if (!status.ok()) {
    return status;
  }
  if (!ticket->completed_) {
    return Status::OK();
  }
  return ticket->status_;
}

Status NoFDBImpl::WaitAsyncRead(NoFDBAsyncReadTicket* ticket) {
  if (ticket == nullptr || !ticket->active_) {
    return Status::InvalidArgument("NoFDB async read ticket is not active");
  }
  AsyncReadThreadState* async_state = GetAsyncReadThreadState(ticket->thread_id_);
  Status status = ValidateAsyncReadThread(async_state);
  if (!status.ok()) {
    return status;
  }
  while (!ticket->completed_) {
    PollAsyncRead(ticket->thread_id_, 0);
    port::AsmVolatilePause();
  }
  return ticket->status_;
}

void NoFDBImpl::ReapAsyncRead(NoFDBAsyncReadTicket* ticket) {
  if (ticket == nullptr || !ticket->active_) {
    return;
  }
  bool ready = false;
  Status status = CheckAsyncRead(ticket, &ready);
  if (!status.ok() && !ready) {
    return;
  }
  if (!ready) {
    return;
  }
  AsyncReadThreadState* async_state = GetAsyncReadThreadState(ticket->thread_id_);
  if (async_state != nullptr && ticket->in_active_list_) {
    RemoveActiveTicket(&async_state->active, ticket);
  }
  for (NoFDBAsyncLowerRead& read : ticket->lower_reads_) {
    if (async_state != nullptr && read.handle.impl != nullptr) {
      async_state->local_read_client.reap_prepared_local_io(&read.handle);
    }
  }
  ReleaseAsyncReadRefs(ticket);
  ticket->ResetAfterReap();
}

NoFDBAsyncReadStats NoFDBImpl::GetAsyncReadStats() const {
  NoFDBAsyncReadStats stats;
  stats.submitted = async_read_submitted_.load(std::memory_order_relaxed);
  stats.completed = async_read_completed_.load(std::memory_order_relaxed);
  stats.memtable_completed =
      async_read_memtable_completed_.load(std::memory_order_relaxed);
  stats.cache_value_completed =
      async_read_cache_value_completed_.load(std::memory_order_relaxed);
  stats.lower_value_submitted =
      async_read_lower_value_submitted_.load(std::memory_order_relaxed);
  stats.cold_table_submitted =
      async_read_cold_table_submitted_.load(std::memory_order_relaxed);
  stats.notfound = async_read_notfound_.load(std::memory_order_relaxed);
  stats.failed = async_read_failed_.load(std::memory_order_relaxed);
  return stats;
}

}  // namespace ROCKSDB_NAMESPACE
