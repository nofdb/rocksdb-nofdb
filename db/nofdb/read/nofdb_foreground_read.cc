#include "db/nofdb/read/nofdb_foreground_read.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <iostream>
#include <limits>
#include <utility>

#include <spdk/env.h>

#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/io/nof_recovery_io.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/read/nofdb_read_value_io.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "port/port.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint32_t kNoFDBMinReadIOSize = 4096;

bool IsReadInFlight(NoFDBForegroundReadState state) {
  return state == NoFDBForegroundReadState::kValueReadInFlight;
}

bool ShouldMeasureReadLatency(const NoFDBForegroundReadTicket* ticket) {
  return NoFDBConfig::enable_read_path_latency_monitor ||
         (ticket != nullptr && ticket->TraceEnabled());
}

uint64_t MaybeReadLatencyNowNs(const NoFDBForegroundReadTicket* ticket) {
  return ShouldMeasureReadLatency(ticket) ? NoFDBForegroundReadTraceNowNs() : 0;
}

void RecordReadTraceUs(NoFDBForegroundReadTicket* ticket, uint64_t start_ns,
                       uint64_t end_ns, uint64_t* out_us) {
  if (ticket == nullptr || !ticket->TraceEnabled() || out_us == nullptr) {
    return;
  }
  *out_us = NoFDBForegroundReadTraceDeltaUs(start_ns, end_ns);
}

void RemoveActiveTicket(std::vector<NoFDBForegroundReadTicket*>* active,
                        NoFDBForegroundReadTicket* ticket) {
  auto it = std::find(active->begin(), active->end(), ticket);
  if (it != active->end()) {
    active->erase(it);
  }
}

}  // namespace

const char* NoFDBForegroundReadLatencyStageName(
    NoFDBForegroundReadLatencyStage stage) {
  switch (stage) {
    case NoFDBForegroundReadLatencyStage::kQueuedWait:
      return "queued_wait";
    case NoFDBForegroundReadLatencyStage::kSubmitForegroundTotal:
      return "submit_foreground_total";
    case NoFDBForegroundReadLatencyStage::kReadKVCacheLookup:
      return "read_kv_cache_lookup";
    case NoFDBForegroundReadLatencyStage::kCaptureRefs:
      return "capture_refs";
    case NoFDBForegroundReadLatencyStage::kMemtableLookup:
      return "memtable_lookup";
    case NoFDBForegroundReadLatencyStage::kReadPlanBuild:
      return "read_plan_build";
    case NoFDBForegroundReadLatencyStage::kValueIOPrepareSubmit:
      return "value_io_prepare_submit";
    case NoFDBForegroundReadLatencyStage::kValueIOWait:
      return "value_io_wait";
    case NoFDBForegroundReadLatencyStage::kDecodeCopy:
      return "decode_copy";
    case NoFDBForegroundReadLatencyStage::kForegroundInternalTotal:
      return "foreground_internal_total";
    case NoFDBForegroundReadLatencyStage::kForegroundCompleteToQueuedComplete:
      return "foreground_complete_to_queued_complete";
    case NoFDBForegroundReadLatencyStage::kQueuedInternalTotal:
      return "queued_internal_total";
    case NoFDBForegroundReadLatencyStage::kCount:
      break;
  }
  return "unknown";
}

uint64_t NoFDBForegroundReadTraceNowNs() {
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

uint64_t NoFDBForegroundReadTraceDeltaUs(uint64_t start_ns, uint64_t end_ns) {
  if (start_ns == 0 || end_ns <= start_ns) {
    return 0;
  }
  return (end_ns - start_ns) / 1000;
}

uint64_t NoFDBImpl::ForegroundReadLatencyNowNs() {
  if (!NoFDBConfig::enable_read_path_latency_monitor) {
    return 0;
  }
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

void NoFDBImpl::RecordForegroundReadLatency(
    NoFDBForegroundReadLatencyStage stage, uint64_t start_ns,
    uint64_t end_ns) {
  if (!NoFDBConfig::enable_read_path_latency_monitor ||
      stage == NoFDBForegroundReadLatencyStage::kCount || start_ns == 0 ||
      end_ns < start_ns) {
    return;
  }
  const size_t idx = static_cast<size_t>(stage);
  const uint64_t delta = end_ns - start_ns;
  AtomicLatencyAggregate& aggregate = foreground_read_latency_[idx];
  aggregate.count.fetch_add(1, std::memory_order_relaxed);
  aggregate.total_ns.fetch_add(delta, std::memory_order_relaxed);
  uint64_t observed = aggregate.max_ns.load(std::memory_order_relaxed);
  while (delta > observed &&
         !aggregate.max_ns.compare_exchange_weak(
             observed, delta, std::memory_order_relaxed,
             std::memory_order_relaxed)) {
  }
}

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

void NoFDBForegroundReadTicket::SetTraceEnabled(bool enabled) {
  trace_requested_ = enabled;
  trace_.Reset();
  trace_.enabled = enabled;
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
  const bool trace_requested = trace_requested_;
  DestroyLookupKey();
  state_ = NoFDBForegroundReadState::kSubmitted;
  source_ = NoFDBForegroundReadSource::kNone;
  status_ = Status::OK();
  read_options_ = ReadOptions();
  thread_id_ = 0;
  key_storage_.clear();
  value_ = nullptr;
  read_kv_cache_checked_ = false;
  read_kv_cache_missed_ = false;
  read_kv_cache_owner_sequence_ = 0;
  read_sequence_ = 0;
  memtables_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  read_ios_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
  monitor_internal_begin_ns_ = 0;
  monitor_value_io_submit_ns_ = 0;
  monitor_value_io_first_poll_ns_ = 0;
  monitor_value_io_last_poll_ns_ = 0;
  monitor_value_io_poll_count_ = 0;
  monitor_completed_ns_ = 0;
  trace_.Reset();
  trace_.enabled = trace_requested;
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
  read_kv_cache_checked_ = false;
  read_kv_cache_missed_ = false;
  read_kv_cache_owner_sequence_ = 0;
  read_sequence_ = 0;
  memtables_.clear();
  version_ = nullptr;
  refs_held_ = false;
  plan_.Clear();
  active_candidate_ = 0;
  value_offset_in_buffer_ = 0;
  value_length_ = 0;
  read_ios_.clear();
  active_ = false;
  completed_ = false;
  in_active_list_ = false;
  monitor_internal_begin_ns_ = 0;
  monitor_value_io_submit_ns_ = 0;
  monitor_value_io_first_poll_ns_ = 0;
  monitor_value_io_last_poll_ns_ = 0;
  monitor_value_io_poll_count_ = 0;
  monitor_completed_ns_ = 0;
  trace_requested_ = false;
  trace_.Reset();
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
  if (ticket != nullptr && status.IsNotFound()) {
    const NoFDBForegroundOwnerState* owner =
        GetForegroundOwner(static_cast<uint32_t>(ticket->thread_id_));
    std::cerr << "NoFDB foreground read notfound complete detail:"
              << " key=" << ticket->key_storage_
              << " owner=" << ticket->thread_id_
              << " source=" << static_cast<int>(source)
              << " read_sequence=" << ticket->read_sequence_
              << " memtable_refs=" << ticket->memtables_.size()
              << " plan_candidates=" << ticket->plan_.candidates.size()
              << " active_candidate=" << ticket->active_candidate_
              << " read_kv_cache_checked="
              << (ticket->read_kv_cache_checked_ ? 1 : 0)
              << " read_kv_cache_missed="
              << (ticket->read_kv_cache_missed_ ? 1 : 0);
    if (owner != nullptr) {
      std::cerr << " owner_next_sequence=" << owner->next_sequence
                << " owner_sequence_limit=" << owner->sequence_limit
                << " owner_applied_sequence="
                << owner->applied_sequence.load(std::memory_order_acquire)
                << " active_mem_epoch=" << owner->active.mem_epoch_id
                << " sealed_epochs=" << owner->sealed_epochs.size();
      if (owner->active.memtable != nullptr) {
        std::cerr << " active_memtable_bytes="
                  << owner->active.memtable->GetInternalSize();
      }
    }
    std::cerr << " status=" << status.ToString() << std::endl;
  }
  if (ticket != nullptr && status.ok() &&
      source != NoFDBForegroundReadSource::kReadKVCache &&
      ticket->read_kv_cache_missed_ && ticket->value_ != nullptr) {
    NoFDBForegroundOwnerState* owner =
        GetForegroundOwner(static_cast<uint32_t>(ticket->thread_id_));
    if (owner != nullptr && owner->read_kv_cache != nullptr &&
        owner->next_sequence == ticket->read_kv_cache_owner_sequence_) {
      owner->read_kv_cache->InsertFromRead(
          ticket->key_storage_,
          Slice(ticket->value_->data(), ticket->value_->size()),
          ticket->read_sequence_);
    }
  }
  ticket->status_ = status;
  ticket->source_ = source;
  ticket->completed_ = true;
  ticket->state_ = status.ok() || status.IsNotFound()
                       ? NoFDBForegroundReadState::kCompleted
                       : NoFDBForegroundReadState::kFailed;
  const uint64_t completed_ns = MaybeReadLatencyNowNs(ticket);
  ticket->monitor_completed_ns_ = completed_ns;
  if (ticket->TraceEnabled()) {
    ticket->trace_.source = source;
    ticket->trace_.foreground_total_us = NoFDBForegroundReadTraceDeltaUs(
        ticket->monitor_internal_begin_ns_, completed_ns);
  }
  RecordForegroundReadLatency(
      NoFDBForegroundReadLatencyStage::kForegroundInternalTotal,
                              ticket->monitor_internal_begin_ns_,
                              completed_ns);
  foreground_read_completed_.fetch_add(1, std::memory_order_relaxed);
  if (status.IsNotFound()) {
    foreground_read_notfound_.fetch_add(1, std::memory_order_relaxed);
  } else if (!status.ok()) {
    foreground_read_failed_.fetch_add(1, std::memory_order_relaxed);
  }
  switch (source) {
    case NoFDBForegroundReadSource::kReadKVCache:
      foreground_read_read_kv_cache_completed_.fetch_add(
          1, std::memory_order_relaxed);
      break;
    case NoFDBForegroundReadSource::kMemtable:
      foreground_read_memtable_completed_.fetch_add(1, std::memory_order_relaxed);
      break;
    case NoFDBForegroundReadSource::kDeletedIndexEntry:
      foreground_read_deleted_index_entry_completed_.fetch_add(
          1, std::memory_order_relaxed);
      break;
    default:
      break;
  }
}

Status NoFDBImpl::SubmitForegroundReadForCandidate(
    ForegroundReadThreadState* state, NoFDBForegroundReadTicket* ticket,
    const NoFDBReadCandidate& candidate) {
  const uint64_t lba_size = nof_initiator_->get_block_size();
  const uint64_t prepare_submit_start = MaybeReadLatencyNowNs(ticket);
  Status status = PrepareForegroundReadThread(state);
  if (!status.ok()) {
    const uint64_t prepare_submit_end = MaybeReadLatencyNowNs(ticket);
    RecordReadTraceUs(ticket, prepare_submit_start, prepare_submit_end,
                      &ticket->trace_.value_io_prepare_submit_us);
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kValueIOPrepareSubmit,
        prepare_submit_start, prepare_submit_end);
    CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kNone);
    return status;
  }

  ticket->read_ios_.clear();
  ticket->value_offset_in_buffer_ = 0;
  ticket->value_length_ = 0;

  if (candidate.has_value_location) {
    NoFDBAlignedReadRange range;
    if (!NoFDBPrepareAlignedValueRead(candidate.value_location, lba_size,
                                      kNoFDBMinReadIOSize, &range)) {
      status = Status::Corruption("invalid foreground read value location");
      const uint64_t prepare_submit_end = MaybeReadLatencyNowNs(ticket);
      RecordReadTraceUs(ticket, prepare_submit_start, prepare_submit_end,
                        &ticket->trace_.value_io_prepare_submit_us);
      RecordForegroundReadLatency(
          NoFDBForegroundReadLatencyStage::kValueIOPrepareSubmit,
          prepare_submit_start, prepare_submit_end);
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    status = ticket->EnsureDmaBuffer(range.aligned_size, lba_size);
    if (!status.ok()) {
      const uint64_t prepare_submit_end = MaybeReadLatencyNowNs(ticket);
      RecordReadTraceUs(ticket, prepare_submit_start, prepare_submit_end,
                        &ticket->trace_.value_io_prepare_submit_us);
      RecordForegroundReadLatency(
          NoFDBForegroundReadLatencyStage::kValueIOPrepareSubmit,
          prepare_submit_start, prepare_submit_end);
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    ticket->read_ios_.reserve(1);
    ticket->read_ios_.emplace_back();
    NoFDBForegroundReadIO& read = ticket->read_ios_.back();
    read.offset = range.aligned_offset;
    read.size = range.aligned_size;
    read.buffer_offset = 0;
    if (ticket->TraceEnabled()) {
      ticket->trace_.value_io_bytes += range.aligned_size;
    }
    int rc = state->local_read_client.submit_prepared_local_read(
        &read.op, read.offset, read.size, ticket->dma_buffer_, &read.handle,
        NoFIOEngineSource::User);
    const uint64_t submit_done = MaybeReadLatencyNowNs(ticket);
    RecordReadTraceUs(ticket, prepare_submit_start, submit_done,
                      &ticket->trace_.value_io_prepare_submit_us);
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kValueIOPrepareSubmit,
        prepare_submit_start, submit_done);
    if (rc != 0 && read.handle.impl == nullptr) {
      status = Status::IOError("submit foreground value read I/O failed");
      CompleteForegroundReadTicket(ticket, status, NoFDBForegroundReadSource::kValueIO);
      return status;
    }
    ticket->value_offset_in_buffer_ = range.value_offset_in_buffer;
    ticket->value_length_ = range.value_length;
    ticket->state_ = NoFDBForegroundReadState::kValueReadInFlight;
    ticket->monitor_value_io_submit_ns_ = submit_done;
    foreground_read_value_io_submitted_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
  }

  ticket->active_candidate_++;
  return AdvanceForegroundReadTicket(state, ticket);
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
                                NoFDBForegroundReadSource::kDeletedIndexEntry);
        return Status::OK();
      }
      if (location.entry_status == EntryStatus::notfound) {
        ticket->active_candidate_++;
        continue;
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
    const uint64_t decode_start = MaybeReadLatencyNowNs(ticket);
    if (ticket->value_ != nullptr) {
      ticket->value_->assign(
          static_cast<char*>(ticket->dma_buffer_) + ticket->value_offset_in_buffer_,
          ticket->value_length_);
    }
    const uint64_t decode_end = MaybeReadLatencyNowNs(ticket);
    RecordReadTraceUs(ticket, decode_start, decode_end,
                      &ticket->trace_.decode_copy_us);
    RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kDecodeCopy,
                                decode_start, decode_end);
    CompleteForegroundReadTicket(ticket, Status::OK(),
                            NoFDBForegroundReadSource::kValueIO);
    return Status::OK();
  }

  return Status::InvalidArgument("foreground read ticket is not in decode state");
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
  const uint64_t submit_start = MaybeReadLatencyNowNs(ticket);
  ticket->monitor_internal_begin_ns_ = submit_start;
  ticket->active_ = true;
  ticket->read_options_ = options;
  ticket->thread_id_ = thread_id;
  ticket->key_storage_ = key.ToString();
  ticket->value_ = value;
  ticket->value_->clear();
  foreground_read_submitted_.fetch_add(1, std::memory_order_relaxed);
  if (background_service_ != nullptr) {
    background_service_->RecordForegroundPressure(true);
  }

  NoFDBForegroundOwnerState* owner =
      GetForegroundOwner(static_cast<uint32_t>(thread_id));
  if (NoFDBConfig::enable_read_kv_cache && ReadKVCacheRuntimeEnabled() &&
      options.snapshot == nullptr &&
      owner != nullptr && owner->read_kv_cache != nullptr) {
    const uint64_t read_kv_cache_start = MaybeReadLatencyNowNs(ticket);
    ticket->read_kv_cache_checked_ = true;
    ticket->read_kv_cache_owner_sequence_ = owner->next_sequence;
    if (owner->read_kv_cache->Get(ticket->key_storage_, ticket->value_)) {
      const uint64_t read_kv_cache_end = MaybeReadLatencyNowNs(ticket);
      RecordReadTraceUs(ticket, read_kv_cache_start, read_kv_cache_end,
                        &ticket->trace_.read_kv_cache_lookup_us);
      RecordForegroundReadLatency(
          NoFDBForegroundReadLatencyStage::kReadKVCacheLookup,
          read_kv_cache_start, read_kv_cache_end);
      CompleteForegroundReadTicket(ticket, Status::OK(),
                                   NoFDBForegroundReadSource::kReadKVCache);
      RecordForegroundReadLatency(
          NoFDBForegroundReadLatencyStage::kSubmitForegroundTotal,
          submit_start, MaybeReadLatencyNowNs(ticket));
      return Status::OK();
    }
    const uint64_t read_kv_cache_end = MaybeReadLatencyNowNs(ticket);
    RecordReadTraceUs(ticket, read_kv_cache_start, read_kv_cache_end,
                      &ticket->trace_.read_kv_cache_lookup_us);
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kReadKVCacheLookup,
        read_kv_cache_start, read_kv_cache_end);
    ticket->read_kv_cache_missed_ = true;
  }

  SequenceNumber sequence = 0;
  const uint64_t capture_refs_start = MaybeReadLatencyNowNs(ticket);
  status = CaptureOwnerPointReadRefs(thread_id, &ticket->memtables_,
                                     &ticket->version_, &sequence);
  const uint64_t capture_refs_end = MaybeReadLatencyNowNs(ticket);
  RecordReadTraceUs(ticket, capture_refs_start, capture_refs_end,
                    &ticket->trace_.capture_refs_us);
  RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kCaptureRefs,
                              capture_refs_start, capture_refs_end);
  if (!status.ok()) {
    ticket->ResetAfterReap();
    return status;
  }
  ticket->refs_held_ = true;
  ticket->ConstructLookupKey(Slice(ticket->key_storage_), sequence);
  ticket->read_sequence_ = sequence;

  SequenceNumber seq = 0;
  SequenceNumber seq_pot = 0;
  bool found = false;
  std::string tmp;
  Status found_status;
  const uint64_t memtable_lookup_start = MaybeReadLatencyNowNs(ticket);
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
  const uint64_t memtable_lookup_end = MaybeReadLatencyNowNs(ticket);
  RecordReadTraceUs(ticket, memtable_lookup_start, memtable_lookup_end,
                    &ticket->trace_.memtable_lookup_us);
  RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kMemtableLookup,
                              memtable_lookup_start, memtable_lookup_end);

  if (found) {
    CompleteForegroundReadTicket(ticket,
                            found_status.ok() ? Status::OK() : found_status,
                            NoFDBForegroundReadSource::kMemtable);
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kSubmitForegroundTotal, submit_start,
        MaybeReadLatencyNowNs(ticket));
    return Status::OK();
  }

  const uint64_t read_plan_start = MaybeReadLatencyNowNs(ticket);
  status = ticket->version_->BuildPointReadPlan(options, *ticket->lookup_key(),
                                                &ticket->plan_);
  if (status.IsTryAgain()) {
    NoFClient runtime_index_client(whoami_of_current_process_, true);
    NoFDBRecoveryIO runtime_index_reader(&runtime_index_client);
    status = ticket->version_->BuildPointReadPlan(options,
                                                  *ticket->lookup_key(),
                                                  &ticket->plan_,
                                                  &runtime_index_reader);
    Status runtime_index_reader_finish = runtime_index_reader.Finish();
    if (status.ok() && !runtime_index_reader_finish.ok()) {
      status = runtime_index_reader_finish;
    }
  }
  const uint64_t read_plan_end = MaybeReadLatencyNowNs(ticket);
  RecordReadTraceUs(ticket, read_plan_start, read_plan_end,
                    &ticket->trace_.read_plan_build_us);
  RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kReadPlanBuild,
                              read_plan_start, read_plan_end);
  if (!status.ok()) {
    if (status.IsNotFound()) {
      const NoFDBForegroundOwnerState* owner =
          GetForegroundOwner(static_cast<uint32_t>(thread_id));
      std::cerr << "NoFDB foreground read miss detail:"
                << " key=" << ticket->key_storage_
                << " owner=" << thread_id
                << " read_sequence=" << ticket->read_sequence_
                << " memtable_refs=" << ticket->memtables_.size()
                << " read_kv_cache_checked="
                << (ticket->read_kv_cache_checked_ ? 1 : 0)
                << " read_kv_cache_missed="
                << (ticket->read_kv_cache_missed_ ? 1 : 0);
      if (owner != nullptr) {
        std::cerr << " owner_next_sequence=" << owner->next_sequence
                  << " owner_sequence_limit=" << owner->sequence_limit
                  << " owner_applied_sequence="
                  << owner->applied_sequence.load(std::memory_order_acquire)
                  << " active_mem_epoch=" << owner->active.mem_epoch_id
                  << " sealed_epochs=" << owner->sealed_epochs.size();
        if (owner->active.memtable != nullptr) {
          std::cerr << " active_memtable_bytes="
                    << owner->active.memtable->GetInternalSize();
        }
      }
      std::cerr << " status=" << status.ToString() << std::endl;
    }
    ReleaseForegroundReadRefs(ticket);
    ticket->ResetAfterReap();
    return status;
  }

  status = AdvanceForegroundReadTicket(read_state, ticket);
  if (!status.ok()) {
    return status;
  }
  RecordForegroundReadLatency(
      NoFDBForegroundReadLatencyStage::kSubmitForegroundTotal, submit_start,
      MaybeReadLatencyNowNs(ticket));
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
    const uint64_t poll_check_ns = MaybeReadLatencyNowNs(ticket);
    if (ticket->TraceEnabled() && poll_check_ns != 0) {
      if (ticket->monitor_value_io_first_poll_ns_ == 0) {
        ticket->monitor_value_io_first_poll_ns_ = poll_check_ns;
        ticket->trace_.value_io_submit_to_first_poll_us =
            NoFDBForegroundReadTraceDeltaUs(ticket->monitor_value_io_submit_ns_,
                                            poll_check_ns);
      }
      ticket->monitor_value_io_last_poll_ns_ = poll_check_ns;
      ticket->monitor_value_io_poll_count_++;
      ticket->trace_.value_io_poll_count =
          ticket->monitor_value_io_poll_count_;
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
      const uint64_t value_io_wait_end = MaybeReadLatencyNowNs(ticket);
      if (ticket->TraceEnabled()) {
        if (ticket->monitor_value_io_last_poll_ns_ != 0) {
          ticket->trace_.value_io_last_poll_to_complete_us =
              NoFDBForegroundReadTraceDeltaUs(
                  ticket->monitor_value_io_last_poll_ns_, value_io_wait_end);
        }
        uint32_t subop_count = 0;
        uint32_t completed_count = 0;
        uint64_t critical_us = 0;
        uint64_t latest_complete_ns = 0;
        for (NoFDBForegroundReadIO& read : ticket->read_ios_) {
          NoFReplicaLatencyBreakdown breakdown;
          if (!read.op.CopyReplicaLatencyBreakdown(&breakdown)) {
            continue;
          }
          const uint32_t count = breakdown.replica_count < NOF_SUB_NUM
                                     ? breakdown.replica_count
                                     : NOF_SUB_NUM;
          subop_count += count;
          for (uint32_t i = 0; i < count; ++i) {
            const NoFReplicaLatencySample& sample = breakdown.replicas[i];
            if (!sample.submitted || !sample.completed) {
              continue;
            }
            completed_count++;
            const uint64_t duration_us = sample.DurationUs();
            if (duration_us > critical_us) {
              critical_us = duration_us;
            }
            if (sample.complete_ns > latest_complete_ns) {
              latest_complete_ns = sample.complete_ns;
            }
          }
        }
        ticket->trace_.value_io_subop_count = subop_count;
        ticket->trace_.value_io_subop_completed_count = completed_count;
        ticket->trace_.value_io_subop_io_us = critical_us;
        ticket->trace_.value_io_subop_to_owner_poll_us =
            NoFDBForegroundReadTraceDeltaUs(latest_complete_ns,
                                            value_io_wait_end);
      }
      RecordReadTraceUs(ticket, ticket->monitor_value_io_submit_ns_,
                        value_io_wait_end,
                        &ticket->trace_.value_io_wait_us);
      RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kValueIOWait,
                                  ticket->monitor_value_io_submit_ns_,
                                  value_io_wait_end);
      CompleteForegroundReadTicket(ticket,
                              Status::IOError("foreground read I/O failed"),
                              NoFDBForegroundReadSource::kValueIO);
    } else {
      const uint64_t value_io_wait_end = MaybeReadLatencyNowNs(ticket);
      if (ticket->TraceEnabled()) {
        if (ticket->monitor_value_io_last_poll_ns_ != 0) {
          ticket->trace_.value_io_last_poll_to_complete_us =
              NoFDBForegroundReadTraceDeltaUs(
                  ticket->monitor_value_io_last_poll_ns_, value_io_wait_end);
        }
        uint32_t subop_count = 0;
        uint32_t completed_count = 0;
        uint64_t critical_us = 0;
        uint64_t latest_complete_ns = 0;
        for (NoFDBForegroundReadIO& read : ticket->read_ios_) {
          NoFReplicaLatencyBreakdown breakdown;
          if (!read.op.CopyReplicaLatencyBreakdown(&breakdown)) {
            continue;
          }
          const uint32_t count = breakdown.replica_count < NOF_SUB_NUM
                                     ? breakdown.replica_count
                                     : NOF_SUB_NUM;
          subop_count += count;
          for (uint32_t i = 0; i < count; ++i) {
            const NoFReplicaLatencySample& sample = breakdown.replicas[i];
            if (!sample.submitted || !sample.completed) {
              continue;
            }
            completed_count++;
            const uint64_t duration_us = sample.DurationUs();
            if (duration_us > critical_us) {
              critical_us = duration_us;
            }
            if (sample.complete_ns > latest_complete_ns) {
              latest_complete_ns = sample.complete_ns;
            }
          }
        }
        ticket->trace_.value_io_subop_count = subop_count;
        ticket->trace_.value_io_subop_completed_count = completed_count;
        ticket->trace_.value_io_subop_io_us = critical_us;
        ticket->trace_.value_io_subop_to_owner_poll_us =
            NoFDBForegroundReadTraceDeltaUs(latest_complete_ns,
                                            value_io_wait_end);
      }
      RecordReadTraceUs(ticket, ticket->monitor_value_io_submit_ns_,
                        value_io_wait_end,
                        &ticket->trace_.value_io_wait_us);
      RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kValueIOWait,
                                  ticket->monitor_value_io_submit_ns_,
                                  value_io_wait_end);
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
  stats.read_kv_cache_completed =
      foreground_read_read_kv_cache_completed_.load(std::memory_order_relaxed);
  stats.memtable_completed =
      foreground_read_memtable_completed_.load(std::memory_order_relaxed);
  stats.deleted_index_entry_completed =
      foreground_read_deleted_index_entry_completed_.load(
          std::memory_order_relaxed);
  stats.value_io_submitted =
      foreground_read_value_io_submitted_.load(std::memory_order_relaxed);
  stats.notfound = foreground_read_notfound_.load(std::memory_order_relaxed);
  stats.failed = foreground_read_failed_.load(std::memory_order_relaxed);
  for (const auto& owner : foreground_owners_) {
    if (owner == nullptr || owner->read_kv_cache == nullptr) {
      continue;
    }
    ReadKVCacheStats cache_stats = owner->read_kv_cache->SnapshotStats();
    stats.read_kv_cache_lookup += cache_stats.lookup;
    stats.read_kv_cache_hit += cache_stats.hit;
    stats.read_kv_cache_miss += cache_stats.miss;
    stats.read_kv_cache_read_insert += cache_stats.read_insert;
    stats.read_kv_cache_put_update_hit += cache_stats.put_update_hit;
    stats.read_kv_cache_put_update_miss_noop +=
        cache_stats.put_update_miss_noop;
    stats.read_kv_cache_recent_write_insert +=
        cache_stats.recent_write_insert;
    stats.read_kv_cache_recent_write_hit += cache_stats.recent_write_hit;
    stats.read_kv_cache_recent_write_promote +=
        cache_stats.recent_write_promote;
    stats.read_kv_cache_put_stale_ignored += cache_stats.put_stale_ignored;
    stats.read_kv_cache_invalidate += cache_stats.invalidate;
    stats.read_kv_cache_evict += cache_stats.evict;
    stats.read_kv_cache_read_partition_evict +=
        cache_stats.read_partition_evict;
    stats.read_kv_cache_recent_write_partition_evict +=
        cache_stats.recent_write_partition_evict;
    stats.read_kv_cache_entries += cache_stats.entries;
    stats.read_kv_cache_read_partition_entries +=
        cache_stats.read_partition_entries;
    stats.read_kv_cache_recent_write_partition_entries +=
        cache_stats.recent_write_partition_entries;
  }
  for (size_t i = 0; i < kNoFDBForegroundReadLatencyStageCount; ++i) {
    stats.latency[i].count =
        foreground_read_latency_[i].count.load(std::memory_order_relaxed);
    stats.latency[i].total_ns =
        foreground_read_latency_[i].total_ns.load(std::memory_order_relaxed);
    stats.latency[i].max_ns =
        foreground_read_latency_[i].max_ns.load(std::memory_order_relaxed);
  }
  return stats;
}

}  // namespace ROCKSDB_NAMESPACE
