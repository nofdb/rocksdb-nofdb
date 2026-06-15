#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <cstring>
#include <utility>

#include "db/nofdb/wal/nofdb_wal_record.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBImpl::EnsureQueuedForegroundWorkers() {
  if (queued_foreground_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  std::lock_guard<std::mutex> guard(queued_foreground_start_mu_);
  if (queued_foreground_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  if (!NoFDBConfig::wal_foreground_pipeline_enabled) {
    return Status::NotSupported(
        "NoFDB queued foreground requires foreground no-buffer WAL");
  }
  if (queued_foreground_workers_.size() < _nofdb_thread_num) {
    return Status::InvalidArgument("NoFDB queued workers are not initialized");
  }
  for (uint64_t i = 0; i < _nofdb_thread_num; ++i) {
    QueuedForegroundWorkerState* worker = queued_foreground_workers_[i].get();
    if (worker == nullptr) {
      return Status::InvalidArgument("NoFDB queued worker state is null");
    }
    worker->stop.store(false, std::memory_order_release);
    worker->outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
    worker->read_outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
    worker->started.store(true, std::memory_order_release);
    worker->worker = std::thread(&NoFDBImpl::QueuedForegroundWorkerLoop, this,
                                 worker);
  }
  queued_foreground_workers_started_.store(true, std::memory_order_release);
  return Status::OK();
}

void NoFDBImpl::StopQueuedForegroundWorkers() {
  if (!queued_foreground_workers_started_.load(std::memory_order_acquire)) {
    return;
  }
  {
    std::lock_guard<std::mutex> guard(queued_foreground_start_mu_);
    if (!queued_foreground_workers_started_.load(std::memory_order_acquire)) {
      return;
    }
    for (auto& worker : queued_foreground_workers_) {
      if (worker != nullptr) {
        worker->stop.store(true, std::memory_order_release);
      }
    }
    for (auto& worker : queued_foreground_workers_) {
      if (worker != nullptr && worker->worker.joinable()) {
        worker->worker.join();
        worker->started.store(false, std::memory_order_release);
      }
    }
    queued_foreground_workers_started_.store(false, std::memory_order_release);
  }
}

Status NoFDBImpl::SubmitQueuedPut(const WriteOptions& options,
                                  const Slice& key, const Slice& value,
                                  uint64_t owner_thread_id,
                                  NoFDBQueuedForegroundTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued write ticket");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued write ticket is active");
  }
  if (options.sync) {
    return Status::NotSupported("NoFDB queued put requires async write options");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok() || route.owner_id >= queued_foreground_workers_.size()) {
    return Status::InvalidArgument("invalid NoFDB queued owner thread id");
  }

  status = EnsureQueuedForegroundWorkers();
  if (!status.ok()) {
    return status;
  }

  QueuedForegroundWorkerState* worker =
      queued_foreground_workers_[route.owner_id].get();
  if (worker == nullptr) {
    return Status::InvalidArgument("NoFDB queued worker is null");
  }
  if (!worker->fatal_status.ok()) {
    return worker->fatal_status;
  }

  ticket->ResetForPut(route.owner_id, key, value);
  if (!worker->queue.Enqueue(ticket)) {
    ticket->ResetAfterReap();
    return Status::Busy("NoFDB queued foreground queue is full");
  }
  return Status::OK();
}

Status NoFDBImpl::SubmitQueuedDelete(const WriteOptions& options,
                                     const Slice& key,
                                     uint64_t owner_thread_id,
                                     NoFDBQueuedForegroundTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued delete ticket");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued delete ticket is active");
  }
  if (options.sync) {
    return Status::NotSupported(
        "NoFDB queued delete requires async write options");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok() || route.owner_id >= queued_foreground_workers_.size()) {
    return Status::InvalidArgument("invalid NoFDB queued owner thread id");
  }

  status = EnsureQueuedForegroundWorkers();
  if (!status.ok()) {
    return status;
  }

  QueuedForegroundWorkerState* worker =
      queued_foreground_workers_[route.owner_id].get();
  if (worker == nullptr) {
    return Status::InvalidArgument("NoFDB queued worker is null");
  }
  if (!worker->fatal_status.ok()) {
    return worker->fatal_status;
  }

  ticket->ResetForDelete(route.owner_id, key);
  if (!worker->queue.Enqueue(ticket)) {
    ticket->ResetAfterReap();
    return Status::Busy("NoFDB queued foreground queue is full");
  }
  return Status::OK();
}

Status NoFDBImpl::SubmitQueuedGet(const ReadOptions& options, const Slice& key,
                                  uint64_t owner_thread_id,
                                  std::string* value,
                                  NoFDBQueuedForegroundTicket* ticket) {
  if (ticket == nullptr || value == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued read ticket/value");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued read ticket is active");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok() || route.owner_id >= queued_foreground_workers_.size()) {
    return Status::InvalidArgument("invalid NoFDB queued owner thread id");
  }

  status = EnsureQueuedForegroundWorkers();
  if (!status.ok()) {
    return status;
  }

  QueuedForegroundWorkerState* worker =
      queued_foreground_workers_[route.owner_id].get();
  if (worker == nullptr) {
    return Status::InvalidArgument("NoFDB queued worker is null");
  }
  if (!worker->fatal_status.ok()) {
    return worker->fatal_status;
  }

  ticket->ResetForGet(route.owner_id, options, key, value);
  if (!worker->queue.Enqueue(ticket)) {
    ticket->ResetAfterReap();
    return Status::Busy("NoFDB queued foreground queue is full");
  }
  return Status::OK();
}

Status NoFDBImpl::CheckQueuedWrite(NoFDBQueuedForegroundTicket* ticket,
                                   bool* ready) {
  if (ready == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued ready pointer");
  }
  *ready = false;
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued write ticket");
  }
  const uint8_t state = ticket->state_.load(std::memory_order_acquire);
  if (state == NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued write ticket is empty");
  }
  if (state == NoFDBQueuedForegroundTicket::kCompleted) {
    *ready = true;
    return ticket->status_;
  }
  return Status::OK();
}

Status NoFDBImpl::WaitQueuedWrite(NoFDBQueuedForegroundTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued write ticket");
  }
  for (;;) {
    bool ready = false;
    Status status = CheckQueuedWrite(ticket, &ready);
    if (!status.ok() && !ready) {
      return status;
    }
    if (ready) {
      return status;
    }
    NoFDBForegroundCpuRelax();
  }
}

void NoFDBImpl::ReapQueuedWrite(NoFDBQueuedForegroundTicket* ticket) {
  if (ticket == nullptr) {
    return;
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kCompleted) {
    return;
  }
  ticket->ResetAfterReap();
}

uint32_t NoFDBImpl::PollQueuedWrite(uint64_t owner_thread_id,
                                    uint32_t budget) {
  (void)budget;
  if (owner_thread_id >= _nofdb_thread_num) {
    return 0;
  }
  return 0;
}

Status NoFDBImpl::CheckQueuedRead(NoFDBQueuedForegroundTicket* ticket,
                                  bool* ready) {
  return CheckQueuedWrite(ticket, ready);
}

Status NoFDBImpl::WaitQueuedRead(NoFDBQueuedForegroundTicket* ticket) {
  return WaitQueuedWrite(ticket);
}

void NoFDBImpl::ReapQueuedRead(NoFDBQueuedForegroundTicket* ticket) {
  ReapQueuedWrite(ticket);
}

uint32_t NoFDBImpl::PollQueuedRead(uint64_t owner_thread_id,
                                   uint32_t budget) {
  return PollQueuedWrite(owner_thread_id, budget);
}

bool NoFDBImpl::CompleteQueuedForegroundReads(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return false;
  }
  bool progress = false;
  PollForegroundRead(state->owner_thread_id, 0);
  for (size_t i = 0; i < state->read_outstanding.size();) {
    NoFDBQueuedForegroundTicket* ticket = state->read_outstanding[i];
    if (ticket == nullptr) {
      state->read_outstanding[i] = state->read_outstanding.back();
      state->read_outstanding.pop_back();
      progress = true;
      continue;
    }
    bool ready = false;
    Status status = CheckForegroundRead(&ticket->read_ticket_, &ready);
    if (!status.ok() && !ready) {
      ReapForegroundRead(&ticket->read_ticket_);
      CompleteQueuedTicket(ticket, status);
      ready = true;
    }
    if (!ready) {
      ++i;
      continue;
    }
    ReapForegroundRead(&ticket->read_ticket_);
    CompleteQueuedTicket(ticket, status);
    if (i + 1 != state->read_outstanding.size()) {
      state->read_outstanding[i] = state->read_outstanding.back();
    }
    state->read_outstanding.pop_back();
    progress = true;
  }
  return progress;
}

bool NoFDBImpl::SubmitNextQueuedForegroundRead(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return false;
  }
  NoFDBQueuedForegroundTicket* ticket = nullptr;
  if (state->deferred_ticket != nullptr) {
    ticket = state->deferred_ticket;
    state->deferred_ticket = nullptr;
  } else if (!state->queue.Dequeue(&ticket)) {
    return false;
  }
  if (ticket == nullptr) {
    return false;
  }
  if (ticket->op_ != NoFDBQueuedForegroundTicket::kGet) {
    state->deferred_ticket = ticket;
    return false;
  }
  uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
  if (!ticket->state_.compare_exchange_strong(
          expected, NoFDBQueuedForegroundTicket::kProcessing,
          std::memory_order_acq_rel, std::memory_order_acquire)) {
    return true;
  }
  Status status = SubmitForegroundRead(ticket->read_options_, ticket->key_,
                                 state->owner_thread_id, ticket->read_value_,
                                 &ticket->read_ticket_);
  if (!status.ok()) {
    CompleteQueuedTicket(ticket, status);
    return true;
  }
  state->read_outstanding.push_back(ticket);
  return true;
}

void NoFDBImpl::CompleteQueuedTicket(NoFDBQueuedForegroundTicket* ticket,
                                     const Status& status) {
  if (ticket == nullptr) {
    return;
  }
  ticket->status_ = status;
  ticket->state_.store(NoFDBQueuedForegroundTicket::kCompleted,
                       std::memory_order_release);
}

bool NoFDBImpl::HasEarlierQueuedWriteForKey(
    const QueuedForegroundWorkerState* state,
    const QueuedForegroundOutstandingBatch& batch,
    uint32_t ticket_index) const {
  if (state == nullptr || ticket_index >= batch.ticket_count ||
      batch.tickets[ticket_index] == nullptr) {
    return false;
  }
  const Slice key = batch.tickets[ticket_index]->key_;
  for (const QueuedForegroundOutstandingBatch& other : state->outstanding) {
    if (other.batch_id > batch.batch_id) {
      continue;
    }
    const uint32_t limit =
        other.batch_id == batch.batch_id ? ticket_index : other.ticket_count;
    for (uint32_t i = 0; i < limit; ++i) {
      NoFDBQueuedForegroundTicket* candidate = other.tickets[i];
      if (candidate == nullptr || other.ticket_completed[i]) {
        continue;
      }
      if (candidate->key_.size() == key.size() &&
          std::memcmp(candidate->key_.data(), key.data(), key.size()) == 0) {
        return true;
      }
    }
  }
  return false;
}

bool NoFDBImpl::CompleteQueuedForegroundBatches(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return false;
  }
  bool progress = false;
  for (size_t i = 0; i < state->outstanding.size();) {
    QueuedForegroundOutstandingBatch& batch = state->outstanding[i];
    if (!batch.wal_ready) {
      bool ready = false;
      Status status =
          batch.wal->CheckForegroundAppend(&batch.wal_ticket, &ready);
      if (!status.ok() && !ready) {
        batch.wal_status = status;
        batch.wal_ready = true;
      } else if (ready) {
        batch.wal_status = status;
        batch.wal_ready = true;
      }
    }
    if (!batch.wal_ready) {
      ++i;
      continue;
    }

    const Status final_status =
        batch.wal_status.ok() ? batch.mem_status : batch.wal_status;
    for (uint32_t ticket_index = 0; ticket_index < batch.ticket_count;
         ++ticket_index) {
      if (batch.ticket_completed[ticket_index]) {
        continue;
      }
      if (final_status.ok() &&
          HasEarlierQueuedWriteForKey(state, batch, ticket_index)) {
        continue;
      }
      CompleteQueuedTicket(batch.tickets[ticket_index], final_status);
      batch.ticket_completed[ticket_index] = true;
      ++batch.completed_count;
      progress = true;
    }
    if (batch.completed_count < batch.ticket_count) {
      ++i;
      continue;
    }
    if (batch.wal != nullptr && batch.wal_ticket.Valid()) {
      batch.wal->ReapForegroundAppend(&batch.wal_ticket);
    }
    if (i + 1 != state->outstanding.size()) {
      state->outstanding[i] = std::move(state->outstanding.back());
    }
    state->outstanding.pop_back();
  }
  return progress;
}

bool NoFDBImpl::DrainQueuedForegroundBatch(
    QueuedForegroundWorkerState* state,
    std::vector<NoFDBQueuedForegroundTicket*>* batch,
    std::vector<NoFDBPutRecord>* records,
    uint64_t* aligned_wal_size) {
  if (state == nullptr || batch == nullptr || records == nullptr ||
      aligned_wal_size == nullptr) {
    return false;
  }
  batch->clear();
  records->clear();
  *aligned_wal_size = 0;

  uint64_t estimated_bytes = nofdb_wal_record::kPointBatchRecordHeaderSize;
  while (batch->size() < NoFDBConfig::foreground_queue_batch_max_records) {
    NoFDBQueuedForegroundTicket* ticket = nullptr;
    if (state->deferred_ticket != nullptr) {
      ticket = state->deferred_ticket;
      state->deferred_ticket = nullptr;
    } else if (!state->queue.Dequeue(&ticket)) {
      break;
    }
    if (ticket == nullptr) {
      continue;
    }
    if (ticket->op_ == NoFDBQueuedForegroundTicket::kGet) {
      state->deferred_ticket = ticket;
      break;
    }
    uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
    if (!ticket->state_.compare_exchange_strong(
            expected, NoFDBQueuedForegroundTicket::kProcessing,
            std::memory_order_acq_rel, std::memory_order_acquire)) {
      continue;
    }

    const uint64_t record_bytes =
        nofdb_wal_record::kPointBatchEntryHeaderSize +
        ticket->key_.size() + ticket->value_.size();
    estimated_bytes += record_bytes;

    NoFDBPutRecord record;
    record.type = ticket->op_ == NoFDBQueuedForegroundTicket::kDelete
                      ? NoFDBForegroundOpType::kDelete
                      : NoFDBForegroundOpType::kPut;
    record.key = ticket->key_;
    record.value = ticket->value_;
    record.sequence = 0;
    batch->push_back(ticket);
    records->push_back(record);

    if (estimated_bytes >= NoFDBConfig::foreground_queue_batch_max_bytes) {
      break;
    }
  }
  if (records->empty()) {
    return false;
  }

  NoFDBForegroundOwnerState* owner = GetForegroundOwner(state->owner_thread_id);
  if (owner == nullptr) {
    for (NoFDBQueuedForegroundTicket* ticket : *batch) {
      CompleteQueuedTicket(
          ticket, Status::InvalidArgument("NoFDB queued owner is null"));
    }
    batch->clear();
    records->clear();
    return true;
  }
  NoFDBWAL* sizing_wal =
      owner->published_wal.load(std::memory_order_acquire);
  if (sizing_wal == nullptr) {
    for (NoFDBQueuedForegroundTicket* ticket : *batch) {
      CompleteQueuedTicket(
          ticket, Status::InvalidArgument("NoFDB queued WAL target is null"));
    }
    batch->clear();
    records->clear();
    return true;
  }
  Status status = sizing_wal->PointBatchSpaceNeeded(
      records->data(), static_cast<uint32_t>(records->size()),
      aligned_wal_size);
  if (!status.ok()) {
    for (NoFDBQueuedForegroundTicket* ticket : *batch) {
      CompleteQueuedTicket(ticket, status);
    }
    batch->clear();
    records->clear();
    return true;
  }
  return true;
}

Status NoFDBImpl::SubmitQueuedForegroundBatch(
    QueuedForegroundWorkerState* state,
    const std::vector<NoFDBQueuedForegroundTicket*>& batch,
    std::vector<NoFDBPutRecord>* records, uint64_t aligned_wal_size) {
  if (state == nullptr || batch.empty() || records == nullptr ||
      records->empty() || batch.size() != records->size()) {
    return Status::InvalidArgument("invalid NoFDB queued foreground batch");
  }
  const uint64_t owner_thread_id = state->owner_thread_id;
  const uint32_t owner_id = static_cast<uint32_t>(owner_thread_id);
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued foreground owner");
  }

  const uint64_t first_sequence =
      AllocateOwnerWriteSequence(owner, records->size());
  for (size_t i = 0; i < records->size(); ++i) {
    (*records)[i].sequence = first_sequence + i;
  }

  ForegroundWriteContext fg_ctx;
  Status status = PrepareForegroundWriteTarget(aligned_wal_size, owner_thread_id,
                                             owner_id, &fg_ctx);
  if (!status.ok()) {
    return status;
  }
  if (fg_ctx.wal == nullptr || fg_ctx.memtable == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued foreground target");
  }

  QueuedForegroundOutstandingBatch outstanding;
  outstanding.wal = fg_ctx.wal;
  outstanding.batch_id = state->next_batch_id++;
  outstanding.ticket_count = static_cast<uint32_t>(batch.size());
  outstanding.completed_count = 0;
  outstanding.ticket_completed.fill(false);
  for (uint32_t i = 0; i < outstanding.ticket_count; ++i) {
    outstanding.tickets[i] = batch[i];
  }

  bool wal_submitted = false;
  for (uint32_t attempt = 0; attempt < 2; ++attempt) {
    status = outstanding.wal->SubmitForegroundOpBatch(
        records->data(), static_cast<uint32_t>(records->size()), owner_thread_id,
        &outstanding.wal_ticket);
    if (status.ok()) {
      wal_submitted = true;
      break;
    }
    if (!status.IsBusy() ||
        outstanding.wal->SpaceLeftForegroundAligned(aligned_wal_size)) {
      break;
    }
    fg_ctx.epoch_guard.Reset();
    status = SlowPrepareForegroundWriteTarget(aligned_wal_size, owner_thread_id,
                                            owner_id, &fg_ctx);
    if (!status.ok()) {
      break;
    }
    outstanding.wal = fg_ctx.wal;
  }
  if (!wal_submitted) {
    return status.ok()
               ? Status::Busy("NoFDB queued foreground WAL submit did not run")
               : status;
  }

  outstanding.mem_status = fg_ctx.memtable->ApplyBatch(
      WriteOptions(), records->data(), records->size());
  fg_ctx.epoch_guard.Reset();
  state->outstanding.push_back(std::move(outstanding));
  return Status::OK();
}

void NoFDBImpl::QueuedForegroundWorkerLoop(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return;
  }
  std::vector<NoFDBQueuedForegroundTicket*> batch;
  std::vector<NoFDBPutRecord> records;
  batch.reserve(NoFDBConfig::foreground_queue_batch_max_records);
  records.reserve(NoFDBConfig::foreground_queue_batch_max_records);

  while (!state->stop.load(std::memory_order_acquire)) {
    bool progress = CompleteQueuedForegroundBatches(state);
    progress = CompleteQueuedForegroundReads(state) || progress;
    if (state->outstanding.size() <
        NoFDBConfig::foreground_queue_max_outstanding_batches) {
      uint64_t aligned_wal_size = 0;
      const bool drained = DrainQueuedForegroundBatch(
          state, &batch, &records, &aligned_wal_size);
      progress = progress || drained;
      if (!batch.empty()) {
        Status status = SubmitQueuedForegroundBatch(state, batch, &records,
                                                    aligned_wal_size);
        if (!status.ok()) {
          for (NoFDBQueuedForegroundTicket* ticket : batch) {
            CompleteQueuedTicket(ticket, status);
          }
        }
      }
    }
    progress = SubmitNextQueuedForegroundRead(state) || progress;
    if (!progress) {
      NoFDBForegroundCpuRelax();
    }
  }

  while (!state->outstanding.empty()) {
    if (!CompleteQueuedForegroundBatches(state)) {
      NoFDBForegroundCpuRelax();
    }
  }
  while (!state->read_outstanding.empty()) {
    if (!CompleteQueuedForegroundReads(state)) {
      NoFDBForegroundCpuRelax();
    }
  }
  if (state->deferred_ticket != nullptr) {
    CompleteQueuedTicket(
        state->deferred_ticket,
        Status::Incomplete("NoFDB queued foreground worker stopped"));
    state->deferred_ticket = nullptr;
  }
  NoFDBQueuedForegroundTicket* ticket = nullptr;
  while (state->queue.Dequeue(&ticket)) {
    CompleteQueuedTicket(
        ticket, Status::Incomplete("NoFDB queued foreground worker stopped"));
  }
}

}  // namespace ROCKSDB_NAMESPACE
