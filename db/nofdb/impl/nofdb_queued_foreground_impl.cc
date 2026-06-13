#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <utility>

#include "db/nofdb/wal/nofdb_wal_record.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint8_t NoFDBForegroundStripeForThread(uint64_t thread_id) {
  return NoFDBConfig::lower_concurrency == 1
             ? 0
             : static_cast<uint8_t>(thread_id %
                                    NoFDBConfig::lower_concurrency);
}

}  // namespace

Status NoFDBImpl::EnsureQueuedForegroundWorkers() {
  if (queued_write_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  std::lock_guard<std::mutex> guard(queued_write_start_mu_);
  if (queued_write_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  if (!NoFDBConfig::wal_direct_foreground_batch) {
    return Status::NotSupported(
        "NoFDB queued foreground requires direct no-buffer WAL");
  }
  if (queued_write_workers_.size() < _nofdb_thread_num) {
    return Status::InvalidArgument("NoFDB queued workers are not initialized");
  }
  for (uint64_t i = 0; i < _nofdb_thread_num; ++i) {
    QueuedForegroundWorkerState* worker = queued_write_workers_[i].get();
    if (worker == nullptr) {
      return Status::InvalidArgument("NoFDB queued worker state is null");
    }
    worker->stop.store(false, std::memory_order_release);
    worker->outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
    worker->started.store(true, std::memory_order_release);
    worker->worker = std::thread(&NoFDBImpl::QueuedForegroundWorkerLoop, this,
                                 worker);
  }
  queued_write_workers_started_.store(true, std::memory_order_release);
  return Status::OK();
}

void NoFDBImpl::StopQueuedForegroundWorkers() {
  if (!queued_write_workers_started_.load(std::memory_order_acquire)) {
    return;
  }
  {
    std::lock_guard<std::mutex> guard(queued_write_start_mu_);
    if (!queued_write_workers_started_.load(std::memory_order_acquire)) {
      return;
    }
    for (auto& worker : queued_write_workers_) {
      if (worker != nullptr) {
        worker->stop.store(true, std::memory_order_release);
      }
    }
    for (auto& worker : queued_write_workers_) {
      if (worker != nullptr && worker->worker.joinable()) {
        worker->worker.join();
        worker->started.store(false, std::memory_order_release);
      }
    }
    queued_write_workers_started_.store(false, std::memory_order_release);
  }
}

Status NoFDBImpl::SubmitQueuedPut(const WriteOptions& options,
                                  const Slice& key, const Slice& value,
                                  uint64_t owner_thread_id,
                                  NoFDBQueuedWriteTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued write ticket");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedWriteTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued write ticket is active");
  }
  if (options.sync) {
    return Status::NotSupported("NoFDB queued put requires async write options");
  }
  if (owner_thread_id >= _nofdb_thread_num ||
      owner_thread_id >= queued_write_workers_.size()) {
    return Status::InvalidArgument("invalid NoFDB queued owner thread id");
  }

  Status status = EnsureQueuedForegroundWorkers();
  if (!status.ok()) {
    return status;
  }

  QueuedForegroundWorkerState* worker =
      queued_write_workers_[owner_thread_id].get();
  if (worker == nullptr) {
    return Status::InvalidArgument("NoFDB queued worker is null");
  }
  if (!worker->fatal_status.ok()) {
    return worker->fatal_status;
  }

  ticket->ResetForSubmit(owner_thread_id, key, value);
  if (!worker->queue.Enqueue(ticket)) {
    ticket->ResetAfterReap();
    return Status::Busy("NoFDB queued foreground queue is full");
  }
  return Status::OK();
}

Status NoFDBImpl::CheckQueuedWrite(NoFDBQueuedWriteTicket* ticket,
                                   bool* ready) {
  if (ready == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued ready pointer");
  }
  *ready = false;
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued write ticket");
  }
  const uint8_t state = ticket->state_.load(std::memory_order_acquire);
  if (state == NoFDBQueuedWriteTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB queued write ticket is empty");
  }
  if (state == NoFDBQueuedWriteTicket::kCompleted) {
    *ready = true;
    return ticket->status_;
  }
  return Status::OK();
}

Status NoFDBImpl::WaitQueuedWrite(NoFDBQueuedWriteTicket* ticket) {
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

void NoFDBImpl::ReapQueuedWrite(NoFDBQueuedWriteTicket* ticket) {
  if (ticket == nullptr) {
    return;
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedWriteTicket::kCompleted) {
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

void NoFDBImpl::CompleteQueuedTicket(NoFDBQueuedWriteTicket* ticket,
                                     const Status& status) {
  if (ticket == nullptr) {
    return;
  }
  ticket->status_ = status;
  ticket->state_.store(NoFDBQueuedWriteTicket::kCompleted,
                       std::memory_order_release);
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
          batch.wal->CheckDirectForegroundAppend(&batch.wal_ticket, &ready);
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
      CompleteQueuedTicket(batch.tickets[ticket_index], final_status);
    }
    if (batch.wal != nullptr && batch.wal_ticket.Valid()) {
      batch.wal->ReapDirectForegroundAppend(&batch.wal_ticket);
    }
    if (i + 1 != state->outstanding.size()) {
      state->outstanding[i] = std::move(state->outstanding.back());
    }
    state->outstanding.pop_back();
    progress = true;
  }
  return progress;
}

bool NoFDBImpl::DrainQueuedForegroundBatch(
    QueuedForegroundWorkerState* state,
    std::vector<NoFDBQueuedWriteTicket*>* batch,
    std::vector<NoFDBPutRecord>* records,
    uint64_t* aligned_wal_size) {
  if (state == nullptr || batch == nullptr || records == nullptr ||
      aligned_wal_size == nullptr) {
    return false;
  }
  batch->clear();
  records->clear();
  *aligned_wal_size = 0;

  uint64_t estimated_bytes = nofdb_wal_record::kCompactPutBatchHeaderSize;
  while (batch->size() < NoFDBConfig::foreground_queue_batch_max_records) {
    NoFDBQueuedWriteTicket* ticket = nullptr;
    if (!state->queue.Dequeue(&ticket)) {
      break;
    }
    if (ticket == nullptr) {
      continue;
    }
    uint8_t expected = NoFDBQueuedWriteTicket::kQueued;
    if (!ticket->state_.compare_exchange_strong(
            expected, NoFDBQueuedWriteTicket::kProcessing,
            std::memory_order_acq_rel, std::memory_order_acquire)) {
      continue;
    }

    const uint64_t record_bytes =
        nofdb_wal_record::kCompactPutBatchEntryHeaderSize +
        ticket->key_.size() + ticket->value_.size();
    estimated_bytes += record_bytes;

    NoFDBPutRecord record;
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

  const uint8_t stripe = NoFDBForegroundStripeForThread(state->owner_thread_id);
  NoFDBWAL* sizing_wal = foreground_wal_[stripe][state->owner_thread_id].load(
      std::memory_order_acquire);
  if (sizing_wal == nullptr) {
    for (NoFDBQueuedWriteTicket* ticket : *batch) {
      CompleteQueuedTicket(
          ticket, Status::InvalidArgument("NoFDB queued WAL target is null"));
    }
    batch->clear();
    records->clear();
    return true;
  }
  Status status = sizing_wal->CompactPutBatchSpaceNeeded(
      records->data(), static_cast<uint32_t>(records->size()),
      aligned_wal_size);
  if (!status.ok()) {
    for (NoFDBQueuedWriteTicket* ticket : *batch) {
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
    const std::vector<NoFDBQueuedWriteTicket*>& batch,
    std::vector<NoFDBPutRecord>* records, uint64_t aligned_wal_size) {
  if (state == nullptr || batch.empty() || records == nullptr ||
      records->empty() || batch.size() != records->size()) {
    return Status::InvalidArgument("invalid NoFDB queued foreground batch");
  }
  const uint64_t owner_thread_id = state->owner_thread_id;
  const uint8_t stripe = NoFDBForegroundStripeForThread(owner_thread_id);

  const uint64_t first_sequence = versions_->AllocateSequenceBlock(records->size());
  for (size_t i = 0; i < records->size(); ++i) {
    (*records)[i].sequence = first_sequence + i;
  }

  DirectForegroundWriteContext fg_ctx;
  Status status = PrepareDirectForegroundPut(aligned_wal_size, owner_thread_id,
                                             stripe, &fg_ctx);
  if (!status.ok()) {
    return status;
  }
  if (fg_ctx.wal == nullptr || fg_ctx.memtable == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued foreground target");
  }

  QueuedForegroundOutstandingBatch outstanding;
  outstanding.wal = fg_ctx.wal;
  outstanding.ticket_count = static_cast<uint32_t>(batch.size());
  for (uint32_t i = 0; i < outstanding.ticket_count; ++i) {
    outstanding.tickets[i] = batch[i];
  }

  bool wal_submitted = false;
  for (uint32_t attempt = 0; attempt < 2; ++attempt) {
    status = outstanding.wal->SubmitDirectForegroundPutBatch(
        records->data(), static_cast<uint32_t>(records->size()), owner_thread_id,
        &outstanding.wal_ticket);
    if (status.ok()) {
      wal_submitted = true;
      break;
    }
    if (!status.IsBusy() ||
        outstanding.wal->SpaceLeftDirectAligned(aligned_wal_size)) {
      break;
    }
    fg_ctx.epoch_guard.Reset();
    status = SlowPrepareDirectForegroundPut(aligned_wal_size, owner_thread_id,
                                            stripe, &fg_ctx);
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

  outstanding.mem_status = fg_ctx.memtable->PutBatch(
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
  std::vector<NoFDBQueuedWriteTicket*> batch;
  std::vector<NoFDBPutRecord> records;
  batch.reserve(NoFDBConfig::foreground_queue_batch_max_records);
  records.reserve(NoFDBConfig::foreground_queue_batch_max_records);

  while (!state->stop.load(std::memory_order_acquire)) {
    bool progress = CompleteQueuedForegroundBatches(state);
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
          for (NoFDBQueuedWriteTicket* ticket : batch) {
            CompleteQueuedTicket(ticket, status);
          }
        }
      }
    }
    if (!progress) {
      NoFDBForegroundCpuRelax();
    }
  }

  while (!state->outstanding.empty()) {
    if (!CompleteQueuedForegroundBatches(state)) {
      NoFDBForegroundCpuRelax();
    }
  }
  NoFDBQueuedWriteTicket* ticket = nullptr;
  while (state->queue.Dequeue(&ticket)) {
    CompleteQueuedTicket(
        ticket, Status::Incomplete("NoFDB queued foreground worker stopped"));
  }
}

}  // namespace ROCKSDB_NAMESPACE
