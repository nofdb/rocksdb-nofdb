#include "db/nofdb/wal/nofdb_wal_pipeline.h"

#include <algorithm>
#include <cstring>

#include <spdk/env.h>

#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_record.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint64_t ClientPayloadBytes(const NoFDBPutRecord* records,
                            uint32_t record_count) {
  uint64_t bytes = 0;
  if (records != nullptr) {
    for (uint32_t i = 0; i < record_count; ++i) {
      bytes += records[i].key.size() + records[i].value.size();
    }
  }
  return bytes;
}

}  // namespace

NoFDBWALPipelineState::NoFDBWALPipelineState(uint64_t thread_num,
                                             uint64_t wal_block_size,
                                             uint64_t slot_size,
                                             uint32_t slot_count,
                                             uint32_t poll_budget,
                                             NoFClient* nof_client)
    : thread_num_(thread_num),
      wal_block_size_(wal_block_size),
      slot_size_(std::max(slot_size, wal_block_size)),
      slot_count_(slot_count),
      poll_budget_(poll_budget),
      nof_client_(nof_client),
      threads_(thread_num) {}

NoFDBWALPipelineState::~NoFDBWALPipelineState() {
  for (auto& thread_state : threads_) {
    if (!thread_state) {
      continue;
    }
    for (auto& slot : thread_state->slots) {
      if (slot.buffer != nullptr) {
        spdk_dma_free(slot.buffer);
        slot.buffer = nullptr;
      }
    }
  }
}

Status NoFDBWALPipelineState::SubmitOpBatch(
    NoFDBWAL* wal, const NoFDBPutRecord* records, uint32_t record_count,
    uint64_t thread_id, NoFDBWALAppendTicket* public_ticket) {
  const uint64_t first_sequence =
      record_count == 0 || records == nullptr ? 0 : records[0].sequence;
  return SubmitRecord(wal, records, record_count, thread_id, first_sequence,
                      public_ticket);
}

Status NoFDBWALPipelineState::SubmitRecord(
    NoFDBWAL* wal, const NoFDBPutRecord* records, uint32_t record_count,
    uint64_t thread_id, uint64_t sequence_nr,
    NoFDBWALAppendTicket* public_ticket) {
  if (wal == nullptr || public_ticket == nullptr || public_ticket->impl_ != nullptr) {
    return Status::InvalidArgument("invalid WAL append ticket");
  }
  ThreadState* thread_state = GetThreadState(thread_id);
  if (thread_state == nullptr) {
    return Status::InvalidArgument("invalid WAL pipeline thread id");
  }
  Status status = InitThreadState(thread_state);
  if (!status.ok()) {
    return status;
  }
  status = ValidateThreadOwner(thread_state);
  if (!status.ok()) {
    return status;
  }
  if (thread_state->frontier_poisoned) {
    return thread_state->frontier_status.ok()
               ? Status::IOError("WAL foreground frontier is poisoned")
               : thread_state->frontier_status;
  }

  uint64_t logical_len = 0;
  uint64_t aligned_len = 0;
  if (records == nullptr || record_count == 0) {
    return Status::InvalidArgument("invalid WAL foreground op batch input");
  }
  status = nofdb_wal_record::PointBatchWALSize(
      records, record_count, wal_block_size_, &logical_len, &aligned_len);
  if (!status.ok()) {
    return status;
  }
  if (aligned_len > slot_size_) {
    return Status::InvalidArgument(
        "WAL foreground op batch exceeds slot capacity");
  }

  Poll(thread_id, poll_budget_);
  Slot* slot = AcquireSlot(thread_state);
  if (slot == nullptr) {
    return Status::Busy("no free WAL foreground pipeline slot");
  }
  Ticket* ticket = AcquireTicket(thread_state);
  if (ticket == nullptr) {
    thread_state->free_slots.push_back(slot->pool_index);
    return Status::Busy("no free WAL foreground pipeline slot");
  }

  slot->state = SlotState::Encoding;
  ticket->state = TicketState::Encoding;
  ticket->ticket_id = thread_state->next_ticket_id++;
  ticket->thread_id = thread_id;
  ticket->sequence_nr = sequence_nr;
  ticket->slot = slot;
  ticket->status = Status::OK();
  ticket->logical_len = logical_len;
  ticket->aligned_len = aligned_len;

  uint64_t reserved_offset = 0;
  uint64_t wal_generation = 0;
  uint64_t record_index = 0;
  status = wal->ReserveForegroundRecord(aligned_len, &reserved_offset,
                                        &wal_generation, &record_index);
  if (!status.ok()) {
    ReleaseTicket(ticket);
    return status;
  }
  ticket->reserved_offset = reserved_offset;
  ticket->wal_generation = wal_generation;
  ticket->record_index = record_index;

  status = EncodeOpBatchRecord(slot, records, record_count, wal_generation,
                               record_index);
  if (!status.ok()) {
    ReleaseTicket(ticket);
    return status;
  }

  ticket->logical_len = slot->logical_len;
  ticket->aligned_len = slot->aligned_len;
  status = Status::OK();

  const int rc = nof_client_->submit_prepared_local_replicated_write(
      &ticket->nof_op, reserved_offset, static_cast<uint32_t>(slot->aligned_len),
      slot->buffer, &ticket->nof_handle, NoFIOEngineSource::WAL);
  if (rc != 0) {
    ticket->status = Status::IOError("NoF local replicated WAL submit failed");
    thread_state->frontier_poisoned = true;
    thread_state->frontier_status = ticket->status;
    ReleaseTicket(ticket);
    return ticket->status;
  }
  if (NoFDBConfig::calculate_write_amplification) {
    wal->_client_write_bytes[thread_id] +=
        ClientPayloadBytes(records, record_count);
    wal->_wal_write_bytes[thread_id] += slot->aligned_len;
  }

  slot->state = SlotState::Submitted;
  ticket->state = TicketState::Submitted;
  ticket->in_frontier_queue = true;
  thread_state->submitted_tickets.push_back(ticket);
  thread_state->frontier_queue.push_back(ticket);
  public_ticket->impl_ = ticket;
  return Status::OK();
}

Status NoFDBWALPipelineState::Check(NoFDBWALAppendTicket* public_ticket,
                                    bool* durable) {
  if (durable == nullptr) {
    return Status::InvalidArgument("invalid WAL append check result");
  }
  *durable = false;
  if (public_ticket == nullptr || public_ticket->impl_ == nullptr) {
    return Status::InvalidArgument("invalid WAL append ticket check");
  }
  auto* ticket = reinterpret_cast<Ticket*>(public_ticket->impl_);
  ThreadState* thread_state = GetThreadState(ticket->thread_id);
  Status status = ValidateThreadOwner(thread_state);
  if (!status.ok()) {
    return status;
  }

  Poll(ticket->thread_id, poll_budget_);
  if (thread_state != nullptr && thread_state->frontier_poisoned &&
      ticket->state == TicketState::Persisted) {
    ticket->state = TicketState::Failed;
    ticket->status = thread_state->frontier_status.ok()
                         ? Status::IOError("WAL foreground frontier is poisoned")
                         : thread_state->frontier_status;
  }
  if (IsReadyToAck(ticket)) {
    *durable = true;
    return ticket->status;
  }
  return Status::OK();
}

void NoFDBWALPipelineState::Reap(NoFDBWALAppendTicket* public_ticket) {
  if (public_ticket == nullptr || public_ticket->impl_ == nullptr) {
    return;
  }
  auto* ticket = reinterpret_cast<Ticket*>(public_ticket->impl_);
  ThreadState* thread_state = GetThreadState(ticket->thread_id);
  if (thread_state != nullptr && thread_state->owner_thread_set &&
      thread_state->owner_thread != std::this_thread::get_id()) {
    return;
  }
  if (!IsReadyToAck(ticket)) {
    return;
  }
  RemoveFromFrontierQueue(thread_state, ticket);
  if (nof_client_ != nullptr && ticket->nof_handle.impl != nullptr) {
    nof_client_->reap_prepared_local_io(&ticket->nof_handle);
  }
  ReleaseTicket(ticket);
  public_ticket->impl_ = nullptr;
}

uint32_t NoFDBWALPipelineState::Poll(uint64_t thread_id, uint32_t budget) {
  ThreadState* thread_state = GetThreadState(thread_id);
  if (thread_state == nullptr || !thread_state->initialized ||
      !thread_state->local_io_prepared || nof_client_ == nullptr) {
    return 0;
  }
  if (thread_state->owner_thread_set &&
      thread_state->owner_thread != std::this_thread::get_id()) {
    return 0;
  }

  uint32_t completed = nof_client_->poll_local_completions(budget);
  for (size_t i = 0; i < thread_state->submitted_tickets.size();) {
    Ticket* ticket = thread_state->submitted_tickets[i];
    if (ticket == nullptr || ticket->state != TicketState::Submitted) {
      thread_state->submitted_tickets[i] =
          thread_state->submitted_tickets.back();
      thread_state->submitted_tickets.pop_back();
      continue;
    }
    MarkCompleted(ticket, nof_client_->check_local_completion(ticket->nof_handle));
    if (ticket->state != TicketState::Submitted) {
      thread_state->submitted_tickets[i] =
          thread_state->submitted_tickets.back();
      thread_state->submitted_tickets.pop_back();
      continue;
    }
    ++i;
  }
  AdvanceDurableFrontier(thread_state);
  return completed;
}

NoFDBWALPipelineState::ThreadState* NoFDBWALPipelineState::GetThreadState(
    uint64_t thread_id) {
  if (thread_id >= thread_num_) {
    return nullptr;
  }
  if (!threads_[thread_id]) {
    std::lock_guard<std::mutex> guard(init_mu_);
    if (!threads_[thread_id]) {
      threads_[thread_id].reset(new ThreadState());
    }
  }
  return threads_[thread_id].get();
}

Status NoFDBWALPipelineState::InitThreadState(ThreadState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid WAL pipeline thread state");
  }
  if (state->initialized) {
    return Status::OK();
  }
  if (nof_client_ == nullptr) {
    return Status::InvalidArgument("NoF client is null");
  }

  if (nof_client_->prepare_local_io() != 0) {
    return Status::IOError("prepare NoF local I/O failed");
  }
  state->local_io_prepared = true;
  state->slots.resize(slot_count_);
  state->tickets.resize(slot_count_);
  state->free_slots.reserve(slot_count_);
  state->free_tickets.reserve(slot_count_);
  state->submitted_tickets.reserve(slot_count_);
  for (uint32_t i = 0; i < slot_count_; ++i) {
    auto& slot = state->slots[i];
    slot.pool_index = i;
    slot.capacity = slot_size_;
    slot.buffer = spdk_dma_zmalloc(slot.capacity, wal_block_size_, nullptr);
    if (slot.buffer == nullptr) {
      return Status::MemoryLimit("allocate WAL foreground DMA slot failed");
    }
    std::memset(slot.buffer, 0, slot.capacity);
    state->free_slots.push_back(i);
    state->tickets[i].pool_index = i;
    state->free_tickets.push_back(i);
  }
  state->initialized = true;
  return Status::OK();
}

Status NoFDBWALPipelineState::ValidateThreadOwner(ThreadState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid WAL pipeline thread state");
  }
  const std::thread::id current_thread = std::this_thread::get_id();
  if (!state->owner_thread_set) {
    state->owner_thread = current_thread;
    state->owner_thread_set = true;
    return Status::OK();
  }
  if (state->owner_thread != current_thread) {
    return Status::InvalidArgument(
        "WAL foreground pipeline handle used from a different OS thread");
  }
  return Status::OK();
}

NoFDBWALPipelineState::Slot* NoFDBWALPipelineState::AcquireSlot(
    ThreadState* state) {
  if (state == nullptr || state->free_slots.empty()) {
    return nullptr;
  }
  const uint32_t index = state->free_slots.back();
  state->free_slots.pop_back();
  return &state->slots[index];
}

NoFDBWALPipelineState::Ticket* NoFDBWALPipelineState::AcquireTicket(
    ThreadState* state) {
  if (state == nullptr || state->free_tickets.empty()) {
    return nullptr;
  }
  const uint32_t index = state->free_tickets.back();
  state->free_tickets.pop_back();
  return &state->tickets[index];
}

Status NoFDBWALPipelineState::EncodeOpBatchRecord(
    Slot* slot, const NoFDBPutRecord* records, uint32_t record_count,
    uint64_t wal_generation, uint64_t record_index) {
  if (slot == nullptr || slot->buffer == nullptr) {
    return Status::InvalidArgument("invalid WAL foreground slot");
  }
  char* out = reinterpret_cast<char*>(slot->buffer);
  Status status = nofdb_wal_record::EncodePointBatchWALRecord(
      out, slot->capacity, wal_block_size_, wal_generation, record_index,
      records, record_count, &slot->logical_len, &slot->aligned_len);
  return status;
}

uint64_t NoFDBWALPipelineState::Align(uint64_t size) const {
  return ((size + wal_block_size_ - 1) / wal_block_size_) * wal_block_size_;
}

bool NoFDBWALPipelineState::IsReadyToAck(const Ticket* ticket) const {
  if (ticket == nullptr) {
    return false;
  }
  return ticket->state == TicketState::Durable ||
         ticket->state == TicketState::Failed;
}

void NoFDBWALPipelineState::ReleaseTicket(Ticket* ticket) {
  if (ticket == nullptr) {
    return;
  }
  if (ticket->state == TicketState::Free) {
    return;
  }
  const uint32_t ticket_pool_index = ticket->pool_index;
  ThreadState* thread_state = GetThreadState(ticket->thread_id);
  if (ticket->slot != nullptr) {
    Slot* slot = ticket->slot;
    const uint32_t slot_pool_index = slot->pool_index;
    ticket->slot->logical_len = 0;
    ticket->slot->aligned_len = 0;
    ticket->slot->state = SlotState::Free;
    if (thread_state != nullptr) {
      thread_state->free_slots.push_back(slot_pool_index);
    }
  }
  ticket->state = TicketState::Free;
  ticket->slot = nullptr;
  ticket->ticket_id = 0;
  ticket->pool_index = ticket_pool_index;
  ticket->thread_id = 0;
  ticket->sequence_nr = 0;
  ticket->wal_generation = 0;
  ticket->record_index = 0;
  ticket->reserved_offset = 0;
  ticket->logical_len = 0;
  ticket->aligned_len = 0;
  ticket->status = Status::OK();
  ticket->nof_handle.impl = nullptr;
  ticket->in_frontier_queue = false;
  if (thread_state != nullptr) {
    thread_state->free_tickets.push_back(ticket_pool_index);
  }
}

void NoFDBWALPipelineState::MarkCompleted(
    Ticket* ticket, NoFIOCompletionStatus completion) {
  if (ticket == nullptr || ticket->state != TicketState::Submitted) {
    return;
  }
  switch (completion) {
    case NoFIOCompletionStatus::Succeeded:
      ticket->state = TicketState::Persisted;
      ticket->status = Status::OK();
      break;
    case NoFIOCompletionStatus::Failed:
      ticket->state = TicketState::Failed;
      ticket->status = Status::IOError("WAL foreground NoF completion failed");
      break;
    case NoFIOCompletionStatus::Canceled:
      ticket->state = TicketState::Failed;
      ticket->status =
          Status::Incomplete("WAL foreground NoF completion canceled");
      break;
    case NoFIOCompletionStatus::Invalid:
      ticket->state = TicketState::Failed;
      ticket->status =
          Status::InvalidArgument("invalid WAL foreground NoF handle");
      break;
    case NoFIOCompletionStatus::InProgress:
    default:
      break;
  }
}

void NoFDBWALPipelineState::AdvanceDurableFrontier(ThreadState* state) {
  if (state == nullptr || state->frontier_poisoned) {
    return;
  }
  const size_t frontier_count = state->frontier_queue.size();
  for (size_t i = 0; i < frontier_count && !state->frontier_queue.empty();
       ++i) {
    Ticket* ticket = state->frontier_queue.front();
    state->frontier_queue.pop_front();
    if (ticket == nullptr) {
      continue;
    }
    if (ticket->state == TicketState::Persisted) {
      ticket->state = TicketState::Durable;
      ticket->in_frontier_queue = false;
      state->durable_ticket_id = ticket->ticket_id;
      state->durable_head_offset = ticket->reserved_offset + ticket->aligned_len;
      continue;
    }
    if (ticket->state == TicketState::Failed) {
      state->frontier_status =
          ticket->status.ok() ? Status::IOError("WAL foreground append failed")
                              : ticket->status;
      ticket->in_frontier_queue = false;
      continue;
    }
    state->frontier_queue.push_back(ticket);
  }
}

void NoFDBWALPipelineState::RemoveFromFrontierQueue(ThreadState* state,
                                                   Ticket* ticket) {
  if (state == nullptr || ticket == nullptr || !ticket->in_frontier_queue) {
    return;
  }
  for (auto iter = state->frontier_queue.begin();
       iter != state->frontier_queue.end(); ++iter) {
    if (*iter == ticket) {
      state->frontier_queue.erase(iter);
      ticket->in_frontier_queue = false;
      return;
    }
  }
  ticket->in_frontier_queue = false;
}

Status NoFDBWAL::SubmitForegroundOpBatch(
    const NoFDBPutRecord* records, uint32_t record_count, uint64_t thread_id,
    NoFDBWALAppendTicket* ticket) {
  if (_foreground_pipeline == nullptr) {
    std::lock_guard<std::mutex> guard(_foreground_pipeline_mu);
    if (_foreground_pipeline == nullptr) {
      _foreground_pipeline.reset(new NoFDBWALPipelineState(
          _thread_num, _buffsize, NoFDBConfig::wal_foreground_pipeline_slot_size,
          NoFDBConfig::wal_foreground_pipeline_slot_count,
          NoFDBConfig::wal_foreground_pipeline_poll_budget, _nof_client));
    }
  }
  return _foreground_pipeline->SubmitOpBatch(this, records, record_count,
                                             thread_id, ticket);
}

Status NoFDBWAL::CheckForegroundAppend(NoFDBWALAppendTicket* ticket,
                                             bool* durable) {
  if (_foreground_pipeline == nullptr) {
    return Status::InvalidArgument("WAL foreground pipeline is not initialized");
  }
  return _foreground_pipeline->Check(ticket, durable);
}

void NoFDBWAL::ReapForegroundAppend(NoFDBWALAppendTicket* ticket) {
  if (_foreground_pipeline == nullptr) {
    return;
  }
  _foreground_pipeline->Reap(ticket);
}

uint32_t NoFDBWAL::PollForegroundAppend(uint64_t thread_id,
                                              uint32_t budget) {
  if (_foreground_pipeline == nullptr) {
    return 0;
  }
  return _foreground_pipeline->Poll(thread_id, budget);
}

Status NoFDBWAL::ReserveForegroundRecord(uint64_t aligned_len,
                                         uint64_t* byte_offset,
                                         uint64_t* wal_generation,
                                         uint64_t* record_index) {
  _lock->lock();
  if (!_log.SpaceLeft(aligned_len, true)) {
    if (byte_offset != nullptr) {
      *byte_offset = 0;
    }
    if (wal_generation != nullptr) {
      *wal_generation = 0;
    }
    if (record_index != nullptr) {
      *record_index = 0;
    }
    _lock->unlock();
    return Status::Busy("NoFDB WAL foreground append range is full");
  }
  Status status = FromStatus(_log.ReserveAppendRange(aligned_len, byte_offset,
                                                     nullptr, true));
  if (status.ok()) {
    if (wal_generation != nullptr) {
      *wal_generation = _generation;
    }
    if (record_index != nullptr) {
      *record_index = _next_record_index++;
    }
  }
  _lock->unlock();
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
