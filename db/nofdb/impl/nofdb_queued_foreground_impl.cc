#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <cstring>
#include <utility>

#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "db/nofdb/wal/nofdb_wal_record.h"

namespace ROCKSDB_NAMESPACE {

namespace {

void RecordQueuedWALBatchDiagnostics(uint32_t record_count,
                                     uint64_t aligned_wal_size) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordCounter("wal_batch_records_sum", record_count);
  NoFDBDiagnosticsRecordCounter("wal_batch_bytes_sum", aligned_wal_size);
  NoFDBDiagnosticsRecordCounter("wal_batch_count", 1);
  if (record_count <= 1) {
    NoFDBDiagnosticsRecordCounter("wal_batch_size_1", 1);
  } else if (record_count == 2) {
    NoFDBDiagnosticsRecordCounter("wal_batch_size_2", 1);
  } else if (record_count <= 4) {
    NoFDBDiagnosticsRecordCounter("wal_batch_size_3_4", 1);
  } else if (record_count <= 8) {
    NoFDBDiagnosticsRecordCounter("wal_batch_size_5_8", 1);
  } else {
    NoFDBDiagnosticsRecordCounter("wal_batch_size_9_16", 1);
  }
#else
  (void)record_count;
  (void)aligned_wal_size;
#endif
}

}  // namespace

Status NoFDBImpl::EnsureQueuedForegroundWorkers() {
  if (queued_foreground_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  std::lock_guard<std::mutex> guard(queued_foreground_start_mu_);
  if (queued_foreground_workers_started_.load(std::memory_order_acquire)) {
    return Status::OK();
  }
  if (!NoFDBConfig::wal_foreground_pipeline_enabled &&
      !NoFDBConfig::wal_buffered_nvmeof_enabled) {
    return Status::NotSupported(
        "NoFDB queued foreground requires foreground WAL runtime");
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
    worker->pending_write.tickets.reserve(
        NoFDBConfig::foreground_queue_batch_max_records);
    worker->pending_write.records.reserve(
        NoFDBConfig::foreground_queue_batch_max_records);
    worker->read_outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
    if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
      Status status = EnsureQueuedWALBufferRuntime(worker);
      if (!status.ok()) {
        return status;
      }
    }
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
  status = CurrentBackgroundError();
  if (!status.ok()) {
    worker->fatal_status = status;
    return status;
  }

  ticket->ResetForPut(route.owner_id, key, value);
  if (!worker->queue.Enqueue(ticket)) {
    ticket->ResetAfterReap();
    return Status::Busy("NoFDB queued foreground queue is full");
  }
  return Status::OK();
}

NoFDBImpl::QueuedForegroundWorkerState* NoFDBImpl::GetOwnerRuntimeState(
    uint64_t owner_thread_id) {
  if (owner_thread_id >= owner_runtime_states_.size()) {
    return nullptr;
  }
  return owner_runtime_states_[owner_thread_id].get();
}

Status NoFDBImpl::AppendOwnerRuntimeWriteTicket(
    QueuedForegroundWorkerState* state, NoFDBOwnerRuntimeTicket* ticket) {
  if (state == nullptr || ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner runtime write ticket");
  }
  if (!state->fatal_status.ok()) {
    return state->fatal_status;
  }
  Status background_status = CurrentBackgroundError();
  if (!background_status.ok()) {
    state->fatal_status = background_status;
    return background_status;
  }
  if (state->outstanding.size() >=
          NoFDBConfig::foreground_queue_max_outstanding_batches &&
      QueuedForegroundPendingBatchFull(state)) {
    return Status::Busy("NoFDB owner runtime WAL pipeline is full");
  }
  const bool trace_enabled = ticket->write_trace_snapshot_.enabled;
  const uint64_t processing_ns =
      trace_enabled ? NoFDBForegroundReadTraceNowNs() : 0;

  QueuedForegroundPendingBatch& pending = state->pending_write;
  if (pending.estimated_bytes == 0) {
    pending.estimated_bytes = nofdb_wal_record::kPointBatchRecordHeaderSize;
  }
  if (QueuedForegroundPendingBatchFull(state)) {
    return Status::Busy("NoFDB owner runtime pending batch is full");
  }

  const uint64_t record_bytes =
      nofdb_wal_record::kPointBatchEntryHeaderSize + ticket->key_.size() +
      ticket->value_.size();
  const uint64_t max_batch_bytes =
      NoFDBConfig::wal_buffered_nvmeof_enabled
          ? NoFDBConfig::wal_buffer_page_size
          : NoFDBConfig::foreground_queue_batch_max_bytes;
  if (pending.estimated_bytes + record_bytes > max_batch_bytes) {
    if (!pending.records.empty()) {
      return Status::Busy("NoFDB owner runtime pending WAL page is full");
    }
    return Status::InvalidArgument("NoFDB owner runtime record exceeds WAL page");
  }

  uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
  if (!ticket->state_.compare_exchange_strong(
          expected, NoFDBQueuedForegroundTicket::kProcessing,
          std::memory_order_acq_rel, std::memory_order_acquire)) {
    return Status::InvalidArgument("NoFDB owner runtime ticket is not queued");
  }
  if (trace_enabled) {
    ticket->monitor_processing_ns_ = processing_ns;
    ticket->write_trace_snapshot_.queue_wait_us =
        NoFDBForegroundReadTraceDeltaUs(ticket->monitor_queued_ns_,
                                        processing_ns);
  }
  pending.estimated_bytes += record_bytes;

  NoFDBPutRecord record;
  record.type = ticket->op_ == NoFDBQueuedForegroundTicket::kDelete
                    ? NoFDBForegroundOpType::kDelete
                    : NoFDBForegroundOpType::kPut;
  record.key = ticket->key_;
  record.value = ticket->value_;
  record.sequence = 0;
  pending.tickets.push_back(ticket);
  pending.records.push_back(record);
  return Status::OK();
}

Status NoFDBImpl::SubmitOwnerRuntimePut(const WriteOptions& options,
                                        const Slice& key, const Slice& value,
                                        uint64_t owner_thread_id,
                                        NoFDBOwnerRuntimeTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner runtime put ticket");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB owner runtime put ticket is active");
  }
  if (options.sync) {
    return Status::NotSupported(
        "NoFDB owner runtime put requires async write options");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok()) {
    return status;
  }
  QueuedForegroundWorkerState* state = GetOwnerRuntimeState(route.owner_id);
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB owner runtime state is null");
  }
  ticket->ResetForPut(route.owner_id, key, value);
  if (ticket->write_trace_snapshot_.enabled) {
    ticket->monitor_queued_ns_ = NoFDBForegroundReadTraceNowNs();
  }
  status = AppendOwnerRuntimeWriteTicket(state, ticket);
  if (status.IsBusy()) {
    PollOwnerRuntime(route.owner_id, 0);
    status = AppendOwnerRuntimeWriteTicket(state, ticket);
  }
  if (!status.ok()) {
    ticket->ResetAfterReap();
  }
  return status;
}

Status NoFDBImpl::SubmitOwnerRuntimeDelete(
    const WriteOptions& options, const Slice& key, uint64_t owner_thread_id,
    NoFDBOwnerRuntimeTicket* ticket) {
  if (ticket == nullptr) {
    return Status::InvalidArgument("invalid NoFDB owner runtime delete ticket");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument(
        "NoFDB owner runtime delete ticket is active");
  }
  if (options.sync) {
    return Status::NotSupported(
        "NoFDB owner runtime delete requires async write options");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok()) {
    return status;
  }
  QueuedForegroundWorkerState* state = GetOwnerRuntimeState(route.owner_id);
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB owner runtime state is null");
  }
  ticket->ResetForDelete(route.owner_id, key);
  if (ticket->write_trace_snapshot_.enabled) {
    ticket->monitor_queued_ns_ = NoFDBForegroundReadTraceNowNs();
  }
  status = AppendOwnerRuntimeWriteTicket(state, ticket);
  if (status.IsBusy()) {
    PollOwnerRuntime(route.owner_id, 0);
    status = AppendOwnerRuntimeWriteTicket(state, ticket);
  }
  if (!status.ok()) {
    ticket->ResetAfterReap();
  }
  return status;
}

Status NoFDBImpl::SubmitOwnerRuntimeGet(const ReadOptions& options,
                                        const Slice& key,
                                        uint64_t owner_thread_id,
                                        std::string* value,
                                        NoFDBOwnerRuntimeTicket* ticket) {
  if (ticket == nullptr || value == nullptr) {
    return Status::InvalidArgument(
        "invalid NoFDB owner runtime read ticket/value");
  }
  if (ticket->state_.load(std::memory_order_acquire) !=
      NoFDBQueuedForegroundTicket::kEmpty) {
    return Status::InvalidArgument("NoFDB owner runtime read ticket is active");
  }
  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok()) {
    return status;
  }
  QueuedForegroundWorkerState* state = GetOwnerRuntimeState(route.owner_id);
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB owner runtime state is null");
  }
  if (!state->fatal_status.ok()) {
    return state->fatal_status;
  }
  status = CurrentBackgroundError();
  if (!status.ok()) {
    state->fatal_status = status;
    return status;
  }

  ticket->ResetForGet(route.owner_id, options, key, value);
  uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
  if (!ticket->state_.compare_exchange_strong(
          expected, NoFDBQueuedForegroundTicket::kProcessing,
          std::memory_order_acq_rel, std::memory_order_acquire)) {
    ticket->ResetAfterReap();
    return Status::InvalidArgument("NoFDB owner runtime read ticket is not queued");
  }
  ticket->monitor_queued_ns_ = ForegroundReadLatencyNowNs();
  ticket->monitor_processing_ns_ = ticket->monitor_queued_ns_;
  status = SubmitForegroundRead(options, key, route.owner_id, value,
                                &ticket->read_ticket_);
  if (!status.ok()) {
    CompleteQueuedTicket(ticket, status);
    return Status::OK();
  }
  state->read_outstanding.push_back(ticket);
  return Status::OK();
}

Status NoFDBImpl::CheckOwnerRuntime(NoFDBOwnerRuntimeTicket* ticket,
                                    bool* ready) {
  return CheckQueuedWrite(ticket, ready);
}

void NoFDBImpl::ReapOwnerRuntime(NoFDBOwnerRuntimeTicket* ticket) {
  ReapQueuedWrite(ticket);
}

uint32_t NoFDBImpl::PollOwnerRuntime(uint64_t owner_thread_id,
                                     uint32_t budget) {
  (void)budget;
  QueuedForegroundWorkerState* state = GetOwnerRuntimeState(owner_thread_id);
  if (state == nullptr) {
    return 0;
  }
  uint32_t progress_count = 0;
  Status background_status = CurrentBackgroundError();
  if (!background_status.ok()) {
    if (FailQueuedForegroundState(state, background_status)) {
      ++progress_count;
    }
    return progress_count;
  }
  if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
    if (CompleteQueuedBufferedWALPages(state)) {
      ++progress_count;
    }
  } else {
    if (CompleteQueuedForegroundBatches(state)) {
      ++progress_count;
    }
  }
  if (CompleteQueuedForegroundReads(state)) {
    ++progress_count;
  }
  if (!state->pending_write.empty()) {
    if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
      bool progress = false;
      Status status = ProcessQueuedForegroundBufferedWrites(state, &progress);
      if (status.ok()) {
        state->pending_write.backpressured = false;
        if (progress) {
          ++progress_count;
        }
      } else if (status.IsBusy()) {
        state->pending_write.backpressured = true;
      } else {
        CompleteQueuedPendingBatch(state, status);
        ++progress_count;
      }
    } else {
      if (state->outstanding.size() <
          NoFDBConfig::foreground_queue_max_outstanding_batches) {
        Status status = SubmitQueuedForegroundBatch(state);
        if (status.ok()) {
          state->pending_write.backpressured = false;
          ++progress_count;
        } else if (status.IsBusy()) {
          state->pending_write.backpressured = true;
        } else {
          CompleteQueuedPendingBatch(state, status);
          ++progress_count;
        }
      }
    }
  }
  if (NoFDBConfig::wal_buffered_nvmeof_enabled &&
      state->pending_write.empty() && MaybeSealIdleBufferedWALPage(state)) {
    ++progress_count;
  }
  return progress_count;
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
  status = CurrentBackgroundError();
  if (!status.ok()) {
    worker->fatal_status = status;
    return status;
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
  status = CurrentBackgroundError();
  if (!status.ok()) {
    worker->fatal_status = status;
    return status;
  }

  ticket->ResetForGet(route.owner_id, options, key, value);
  ticket->monitor_queued_ns_ = ForegroundReadLatencyNowNs();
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
      ticket->monitor_foreground_completed_ns_ =
          ticket->read_ticket_.monitor_completed_ns_;
      if (ticket->read_ticket_.TraceEnabled()) {
        ticket->read_trace_snapshot_ = ticket->read_ticket_.trace();
      }
      ReapForegroundRead(&ticket->read_ticket_);
      CompleteQueuedTicket(ticket, status);
      ready = true;
    }
    if (!ready) {
      ++i;
      continue;
    }
    ticket->monitor_foreground_completed_ns_ =
        ticket->read_ticket_.monitor_completed_ns_;
    if (ticket->read_ticket_.TraceEnabled()) {
      ticket->read_trace_snapshot_ = ticket->read_ticket_.trace();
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
  ticket->monitor_processing_ns_ = ForegroundReadLatencyNowNs();
  RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage::kQueuedWait,
                              ticket->monitor_queued_ns_,
                              ticket->monitor_processing_ns_);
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
  MaintainReadKVCacheForCompletedWrite(ticket, status);
  if (ticket->op_ == NoFDBQueuedForegroundTicket::kGet) {
    const bool trace_enabled = ticket->read_trace_snapshot_.enabled;
    const uint64_t complete_ns =
        (trace_enabled || NoFDBConfig::enable_read_path_latency_monitor)
            ? NoFDBForegroundReadTraceNowNs()
            : 0;
    if (trace_enabled) {
      ticket->read_trace_snapshot_.queued_complete_delay_us =
          NoFDBForegroundReadTraceDeltaUs(
              ticket->monitor_foreground_completed_ns_, complete_ns);
    }
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kForegroundCompleteToQueuedComplete,
        ticket->monitor_foreground_completed_ns_, complete_ns);
    RecordForegroundReadLatency(
        NoFDBForegroundReadLatencyStage::kQueuedInternalTotal,
        ticket->monitor_queued_ns_, complete_ns);
  } else if (ticket->write_trace_snapshot_.enabled) {
    const uint64_t complete_ns = NoFDBForegroundReadTraceNowNs();
    ticket->write_trace_snapshot_.queued_complete_delay_us =
        NoFDBForegroundReadTraceDeltaUs(
            ticket->monitor_foreground_completed_ns_, complete_ns);
  }
  ticket->status_ = status;
  ticket->state_.store(NoFDBQueuedForegroundTicket::kCompleted,
                       std::memory_order_release);
}

void NoFDBImpl::MaintainReadKVCacheForCompletedWrite(
    NoFDBQueuedForegroundTicket* ticket, const Status& status) {
  if (ticket == nullptr || !status.ok() ||
      !NoFDBConfig::enable_read_kv_cache ||
      !ReadKVCacheRuntimeEnabled() ||
      (ticket->op_ != NoFDBQueuedForegroundTicket::kPut &&
       ticket->op_ != NoFDBQueuedForegroundTicket::kDelete)) {
    return;
  }
  NoFDBForegroundOwnerState* owner =
      GetForegroundOwner(static_cast<uint32_t>(ticket->owner_thread_id_));
  if (owner == nullptr || owner->read_kv_cache == nullptr) {
    return;
  }
  if (ticket->op_ == NoFDBQueuedForegroundTicket::kPut) {
    owner->read_kv_cache->InsertOrUpdateFromPut(
        ticket->key_, ticket->value_, ticket->sequence_);
  } else {
    owner->read_kv_cache->Erase(ticket->key_);
  }
}

Status NoFDBImpl::EnsureQueuedWALBufferRuntime(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL buffer worker state");
  }
  if (state->wal_buffer_pool != nullptr) {
    return Status::OK();
  }
  if (NoFDBConfig::wal_buffer_page_size != NoFDBConfig::wal_block_size) {
    return Status::InvalidArgument(
        "NoFDB WAL buffer page size must match WAL block size");
  }
  if (NoFDBConfig::wal_buffer_reserved_pages_per_owner <
      2 * NoFDBConfig::wal_buffer_max_submitted_pages_per_owner) {
    return Status::InvalidArgument(
        "NoFDB WAL buffer reserved pages must cover submitted pages");
  }
  state->wal_buffer_pool.reset(new NoFDBWALBufferPagePool(
      NoFDBConfig::wal_buffer_page_size,
      NoFDBConfig::wal_buffer_reserved_pages_per_owner));
  return state->wal_buffer_pool->Init();
}

Status NoFDBImpl::SealActiveBufferedWALPage(
    QueuedForegroundWorkerState* state, NoFDBWALPageSealReason reason) {
  if (state == nullptr || state->wal_buffer_active == nullptr) {
    return Status::OK();
  }
  NoFDBWALBufferPage* page = state->wal_buffer_active;
  state->wal_buffer_active = nullptr;
  if (page->empty()) {
    if (state->wal_buffer_pool != nullptr) {
      state->wal_buffer_pool->Release(page);
    }
    return Status::OK();
  }
  Status status = page->Seal(reason);
  if (!status.ok()) {
    return status;
  }
  state->wal_buffer_pages_sealed.fetch_add(1, std::memory_order_relaxed);
  state->wal_buffer_sealed.push_back(page);
  return Status::OK();
}

bool NoFDBImpl::MaybeSealIdleBufferedWALPage(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr || state->wal_buffer_active == nullptr ||
      NoFDBConfig::wal_buffer_idle_poll_threshold == 0) {
    return false;
  }
  ++state->wal_buffer_idle_poll_count;
  if (state->wal_buffer_idle_poll_count <
      NoFDBConfig::wal_buffer_idle_poll_threshold) {
    return false;
  }
  state->wal_buffer_idle_poll_count = 0;
  Status status =
      SealActiveBufferedWALPage(state, NoFDBWALPageSealReason::kIdle);
  if (!status.ok()) {
    state->fatal_status = status;
    return false;
  }
  return true;
}

Status NoFDBImpl::SubmitSealedBufferedWALPage(
    QueuedForegroundWorkerState* state, NoFDBWALBufferPage* page) {
  if (state == nullptr || page == nullptr || page->wal() == nullptr) {
    return Status::InvalidArgument("invalid NoFDB sealed WAL buffer page");
  }
  if (page->state() != NoFDBWALPageState::kSealed) {
    return Status::InvalidArgument("NoFDB WAL buffer page is not sealed");
  }
  const uint64_t byte_offset = page->byte_offset();
  Status status =
      page->FinalizeForSubmit(page->wal_generation(), page->record_index());
  if (!status.ok()) {
    return status;
  }
  status = page->wal()->SubmitForegroundBufferedRecord(
      byte_offset, page->data(), page->page_size(), page->mutable_nof_op(),
      page->mutable_nof_handle());
  if (!status.ok()) {
    return status;
  }
  page->wal()->RecordForegroundBufferedWriteBytes(
      state->owner_thread_id, page->client_payload_bytes(), page->page_size());
  page->MarkSubmitted(byte_offset);
  state->wal_buffer_pages_submitted.fetch_add(1, std::memory_order_relaxed);
  state->wal_buffer_submitted.push_back(page);
  return Status::OK();
}

bool NoFDBImpl::CompleteQueuedBufferedWALPages(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr || state->wal_buffer_pool == nullptr) {
    return false;
  }
  bool progress = false;
  for (NoFDBWALBufferPage* page : state->wal_buffer_submitted) {
    if (page != nullptr && page->wal() != nullptr) {
      page->wal()->PollForegroundBufferedRecord(state->owner_thread_id, 0);
    }
  }
  for (size_t i = 0; i < state->wal_buffer_submitted.size();) {
    NoFDBWALBufferPage* page = state->wal_buffer_submitted[i];
    if (page == nullptr || page->wal() == nullptr) {
      if (i + 1 != state->wal_buffer_submitted.size()) {
        state->wal_buffer_submitted[i] = state->wal_buffer_submitted.back();
      }
      state->wal_buffer_submitted.pop_back();
      progress = true;
      continue;
    }
    const NoFIOCompletionStatus completion =
        page->wal()->CheckForegroundBufferedRecord(page->nof_handle());
    if (completion == NoFIOCompletionStatus::InProgress) {
      ++i;
      continue;
    }
    if (completion == NoFIOCompletionStatus::Succeeded) {
      page->wal()->ReapForegroundBufferedRecord(page->mutable_nof_handle());
      page->MarkCompleted();
      state->wal_buffer_pages_completed.fetch_add(1,
                                                  std::memory_order_relaxed);
      state->wal_buffer_pool->Release(page);
    } else {
      page->wal()->ReapForegroundBufferedRecord(page->mutable_nof_handle());
      page->MarkFailed();
      state->wal_buffer_pages_failed.fetch_add(1,
                                               std::memory_order_relaxed);
      state->fatal_status = Status::IOError("NoFDB buffered WAL page failed");
      state->wal_buffer_pool->Release(page);
    }
    if (i + 1 != state->wal_buffer_submitted.size()) {
      state->wal_buffer_submitted[i] = state->wal_buffer_submitted.back();
    }
    state->wal_buffer_submitted.pop_back();
    progress = true;
  }

  while (!state->wal_buffer_sealed.empty() &&
         state->wal_buffer_submitted.size() <
             NoFDBConfig::wal_buffer_max_submitted_pages_per_owner) {
    NoFDBWALBufferPage* page = state->wal_buffer_sealed.front();
    Status status = SubmitSealedBufferedWALPage(state, page);
    if (!status.ok()) {
      if (status.IsBusy()) {
        break;
      }
      state->fatal_status = status;
      break;
    }
    state->wal_buffer_sealed.pop_front();
    progress = true;
  }
  return progress;
}

Status NoFDBImpl::ProcessQueuedForegroundBufferedWrites(
    QueuedForegroundWorkerState* state, bool* progress) {
  if (progress != nullptr) {
    *progress = false;
  }
  if (state == nullptr || state->pending_write.empty() ||
      state->pending_write.records.size() !=
          state->pending_write.tickets.size()) {
    return Status::OK();
  }
  Status status = EnsureQueuedWALBufferRuntime(state);
  if (!status.ok()) {
    return status;
  }
  if (!state->fatal_status.ok()) {
    return state->fatal_status;
  }

  QueuedForegroundPendingBatch& pending = state->pending_write;
  for (const NoFDBPutRecord& record : pending.records) {
    const uint64_t entry_size = NoFDBWALBufferPage::EntryEncodedSize(record);
    if (entry_size > NoFDBWALBufferPage::PayloadCapacity(
                         NoFDBConfig::wal_buffer_page_size)) {
      return Status::InvalidArgument(
          "NoFDB WAL buffered write exceeds one 4KiB page");
    }
  }

  const uint64_t owner_thread_id = state->owner_thread_id;
  const uint32_t owner_id = static_cast<uint32_t>(owner_thread_id);
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB buffered foreground owner");
  }

  ForegroundWriteContext fg_ctx;
  status = PrepareForegroundWriteTarget(
      NoFDBConfig::wal_buffer_page_size, owner_thread_id, owner_id, &fg_ctx);
  if (!status.ok()) {
    return status;
  }
  if (fg_ctx.wal == nullptr || fg_ctx.memtable == nullptr) {
    return Status::InvalidArgument("invalid NoFDB buffered foreground target");
  }
  if (state->wal_buffer_active != nullptr &&
      state->wal_buffer_active->wal() != fg_ctx.wal) {
    status = SealActiveBufferedWALPage(state,
                                       NoFDBWALPageSealReason::kWalRotate);
    if (!status.ok()) {
      return status;
    }
  }

  if (pending.sequence_assigned_count > pending.records.size()) {
    return Status::Corruption("NoFDB buffered sequence prefix exceeds batch");
  }
  if (pending.sequence_assigned_count < pending.records.size()) {
    const size_t assign_start = pending.sequence_assigned_count;
    const size_t assign_count = pending.records.size() - assign_start;
    const uint64_t first_sequence =
        AllocateOwnerWriteSequence(owner, assign_count);
    for (size_t i = 0; i < assign_count; ++i) {
      pending.records[assign_start + i].sequence = first_sequence + i;
      pending.tickets[assign_start + i]->sequence_ = first_sequence + i;
    }
    pending.sequence_assigned_count = pending.records.size();
  }

  const size_t free_pages = state->wal_buffer_pool->FreeCount();
  size_t required_new_pages = 0;
  uint64_t simulated_remaining =
      state->wal_buffer_active != nullptr
          ? state->wal_buffer_active->RemainingBytes()
          : 0;
  for (const NoFDBPutRecord& record : pending.records) {
    const uint64_t entry_size = NoFDBWALBufferPage::EntryEncodedSize(record);
    if (entry_size > simulated_remaining) {
      ++required_new_pages;
      simulated_remaining =
          NoFDBWALBufferPage::PayloadCapacity(NoFDBConfig::wal_buffer_page_size);
    }
    simulated_remaining -= entry_size;
  }
  if (required_new_pages > free_pages) {
    return Status::Busy("NoFDB WAL buffer page pool lacks free pages");
  }

  for (const NoFDBPutRecord& record : pending.records) {
    if (state->wal_buffer_active == nullptr) {
      uint64_t byte_offset = 0;
      uint64_t wal_generation = 0;
      uint64_t record_index = 0;
      status = fg_ctx.wal->ReserveForegroundBufferedRecord(
          NoFDBConfig::wal_buffer_page_size, &byte_offset, &wal_generation,
          &record_index);
      if (!status.ok()) {
        return status;
      }
      status = state->wal_buffer_pool->Acquire(
          fg_ctx.wal, state->wal_buffer_next_page_id++, byte_offset,
          wal_generation, record_index, &state->wal_buffer_active);
      if (!status.ok()) {
        return status;
      }
    }
    if (!state->wal_buffer_active->CanAppend(record)) {
      status =
          SealActiveBufferedWALPage(state, NoFDBWALPageSealReason::kFull);
      if (!status.ok()) {
        return status;
      }
      uint64_t byte_offset = 0;
      uint64_t wal_generation = 0;
      uint64_t record_index = 0;
      status = fg_ctx.wal->ReserveForegroundBufferedRecord(
          NoFDBConfig::wal_buffer_page_size, &byte_offset, &wal_generation,
          &record_index);
      if (!status.ok()) {
        return status;
      }
      status = state->wal_buffer_pool->Acquire(
          fg_ctx.wal, state->wal_buffer_next_page_id++, byte_offset,
          wal_generation, record_index, &state->wal_buffer_active);
      if (!status.ok()) {
        return status;
      }
    }
    status = state->wal_buffer_active->Append(record);
    if (!status.ok()) {
      return status;
    }
    if (state->wal_buffer_active->full()) {
      status = SealActiveBufferedWALPage(
          state, NoFDBWALPageSealReason::kExactFull);
      if (!status.ok()) {
        return status;
      }
    }
  }

  RecordQueuedWALBatchDiagnostics(
      static_cast<uint32_t>(pending.records.size()),
      NoFDBConfig::wal_buffer_page_size);
  uint64_t client_payload_bytes = 0;
  for (const NoFDBPutRecord& record : pending.records) {
    client_payload_bytes += record.key.size() + record.value.size();
  }
  state->wal_buffer_records_buffered.fetch_add(
      pending.records.size(), std::memory_order_relaxed);
  state->wal_buffer_client_payload_bytes.fetch_add(
      client_payload_bytes, std::memory_order_relaxed);
  Status mem_status = fg_ctx.memtable->ApplyBatch(
      WriteOptions(), pending.records.data(), pending.records.size());
  if (mem_status.ok() && !pending.records.empty()) {
    owner->applied_sequence.store(pending.records.back().sequence,
                                  std::memory_order_release);
  }
  fg_ctx.epoch_guard.Reset();
  for (NoFDBQueuedForegroundTicket* ticket : pending.tickets) {
    CompleteQueuedTicket(ticket, mem_status);
  }
  pending.Reset();
  state->wal_buffer_idle_poll_count = 0;
  if (progress != nullptr) {
    *progress = true;
  }
  if (!mem_status.ok()) {
    state->fatal_status = mem_status;
  }
  return mem_status;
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
    NoFReplicaLatencyBreakdown nof_replica_latency;
    const bool have_nof_replica_latency =
        batch.wal != nullptr && batch.wal_ticket.Valid() &&
        batch.wal->CopyForegroundAppendReplicaLatency(&batch.wal_ticket,
                                                      &nof_replica_latency);
    for (uint32_t ticket_index = 0; ticket_index < batch.ticket_count;
         ++ticket_index) {
      if (batch.ticket_completed[ticket_index]) {
        continue;
      }
      if (final_status.ok() &&
          HasEarlierQueuedWriteForKey(state, batch, ticket_index)) {
        continue;
      }
      if (have_nof_replica_latency) {
        batch.tickets[ticket_index]->nof_replica_latency_ =
            nof_replica_latency;
      }
      if (batch.tickets[ticket_index]->write_trace_snapshot_.enabled) {
        const uint64_t complete_ns = NoFDBForegroundReadTraceNowNs();
        batch.tickets[ticket_index]->monitor_foreground_completed_ns_ =
            complete_ns;
        batch.tickets[ticket_index]->write_trace_snapshot_.wal_wait_us =
            NoFDBForegroundReadTraceDeltaUs(batch.wal_submit_end_ns,
                                            complete_ns);
        batch.tickets[ticket_index]->write_trace_snapshot_.foreground_total_us =
            NoFDBForegroundReadTraceDeltaUs(
                batch.tickets[ticket_index]->monitor_queued_ns_, complete_ns);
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

bool NoFDBImpl::QueuedForegroundPendingBatchFull(
    const QueuedForegroundWorkerState* state) const {
  if (state == nullptr) {
    return true;
  }
  const QueuedForegroundPendingBatch& pending = state->pending_write;
  const uint64_t max_batch_bytes =
      NoFDBConfig::wal_buffered_nvmeof_enabled
          ? NoFDBConfig::wal_buffer_page_size
          : NoFDBConfig::foreground_queue_batch_max_bytes;
  return pending.records.size() >=
             NoFDBConfig::foreground_queue_batch_max_records ||
         pending.estimated_bytes >= max_batch_bytes;
}

bool NoFDBImpl::DrainQueuedForegroundBatch(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr || QueuedForegroundPendingBatchFull(state)) {
    return false;
  }

  QueuedForegroundPendingBatch& pending = state->pending_write;
  if (pending.estimated_bytes == 0) {
    pending.estimated_bytes = nofdb_wal_record::kPointBatchRecordHeaderSize;
  }

  bool progress = false;
  while (!QueuedForegroundPendingBatchFull(state)) {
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

    const uint64_t record_bytes =
        nofdb_wal_record::kPointBatchEntryHeaderSize +
        ticket->key_.size() + ticket->value_.size();
    const uint64_t max_batch_bytes =
        NoFDBConfig::wal_buffered_nvmeof_enabled
            ? NoFDBConfig::wal_buffer_page_size
            : NoFDBConfig::foreground_queue_batch_max_bytes;
    if (pending.estimated_bytes + record_bytes > max_batch_bytes) {
      if (!pending.records.empty()) {
        state->deferred_ticket = ticket;
        break;
      }
      uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
      if (ticket->state_.compare_exchange_strong(
              expected, NoFDBQueuedForegroundTicket::kProcessing,
              std::memory_order_acq_rel, std::memory_order_acquire)) {
        CompleteQueuedTicket(
            ticket, Status::InvalidArgument(
                        "NoFDB queued record exceeds WAL buffer page"));
        progress = true;
      }
      continue;
    }
    uint8_t expected = NoFDBQueuedForegroundTicket::kQueued;
    if (!ticket->state_.compare_exchange_strong(
            expected, NoFDBQueuedForegroundTicket::kProcessing,
            std::memory_order_acq_rel, std::memory_order_acquire)) {
      continue;
    }
    pending.estimated_bytes += record_bytes;

    NoFDBPutRecord record;
    record.type = ticket->op_ == NoFDBQueuedForegroundTicket::kDelete
                      ? NoFDBForegroundOpType::kDelete
                      : NoFDBForegroundOpType::kPut;
    record.key = ticket->key_;
    record.value = ticket->value_;
    record.sequence = 0;
    pending.tickets.push_back(ticket);
    pending.records.push_back(record);
    progress = true;
  }

  return progress;
}

Status NoFDBImpl::ComputeQueuedForegroundPendingWALSize(
    QueuedForegroundWorkerState* state, uint64_t* aligned_wal_size) {
  if (aligned_wal_size == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued WAL size output");
  }
  *aligned_wal_size = 0;
  if (state == nullptr || state->pending_write.records.empty()) {
    return Status::InvalidArgument("NoFDB queued pending batch is empty");
  }
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(state->owner_thread_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("NoFDB queued owner is null");
  }
  NoFDBWAL* sizing_wal =
      owner->published_wal.load(std::memory_order_acquire);
  if (sizing_wal == nullptr) {
    return Status::InvalidArgument("NoFDB queued WAL target is null");
  }
  return sizing_wal->PointBatchSpaceNeeded(
      state->pending_write.records.data(),
      static_cast<uint32_t>(state->pending_write.records.size()),
      aligned_wal_size);
}

Status NoFDBImpl::SubmitQueuedForegroundBatch(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr || state->pending_write.empty() ||
      state->pending_write.tickets.size() !=
          state->pending_write.records.size()) {
    return Status::InvalidArgument("invalid NoFDB queued foreground batch");
  }
  if (state->outstanding.size() >=
      NoFDBConfig::foreground_queue_max_outstanding_batches) {
    return Status::Busy("NoFDB queued foreground WAL pipeline is full");
  }

  QueuedForegroundPendingBatch& pending = state->pending_write;
  bool trace_enabled = false;
  for (NoFDBQueuedForegroundTicket* ticket : pending.tickets) {
    if (ticket != nullptr && ticket->write_trace_snapshot_.enabled) {
      trace_enabled = true;
      break;
    }
  }
  const uint64_t batch_submit_begin_ns =
      trace_enabled ? NoFDBForegroundReadTraceNowNs() : 0;
  uint64_t wal_size_begin_ns = 0;
  uint64_t wal_size_end_ns = 0;
  uint64_t prepare_begin_ns = 0;
  uint64_t prepare_end_ns = 0;
  uint64_t sequence_begin_ns = 0;
  uint64_t sequence_end_ns = 0;
  uint64_t wal_submit_begin_ns = 0;
  uint64_t wal_submit_end_ns = 0;
  uint64_t memtable_apply_begin_ns = 0;
  uint64_t memtable_apply_end_ns = 0;
  uint64_t aligned_wal_size = 0;
  if (trace_enabled) {
    wal_size_begin_ns = NoFDBForegroundReadTraceNowNs();
  }
  Status status =
      ComputeQueuedForegroundPendingWALSize(state, &aligned_wal_size);
  if (trace_enabled) {
    wal_size_end_ns = NoFDBForegroundReadTraceNowNs();
  }
  if (!status.ok()) {
    return status;
  }

  const uint64_t owner_thread_id = state->owner_thread_id;
  const uint32_t owner_id = static_cast<uint32_t>(owner_thread_id);
  NoFDBForegroundOwnerState* owner = GetForegroundOwner(owner_id);
  if (owner == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued foreground owner");
  }

  ForegroundWriteContext fg_ctx;
  if (trace_enabled) {
    prepare_begin_ns = NoFDBForegroundReadTraceNowNs();
  }
  status = PrepareForegroundWriteTarget(aligned_wal_size, owner_thread_id,
                                        owner_id, &fg_ctx);
  if (trace_enabled) {
    prepare_end_ns = NoFDBForegroundReadTraceNowNs();
  }
  if (!status.ok()) {
    return status;
  }
  if (fg_ctx.wal == nullptr || fg_ctx.memtable == nullptr) {
    return Status::InvalidArgument("invalid NoFDB queued foreground target");
  }

  QueuedForegroundOutstandingBatch outstanding;
  outstanding.wal = fg_ctx.wal;
  outstanding.batch_id = state->next_batch_id++;
  outstanding.ticket_count = static_cast<uint32_t>(pending.tickets.size());
  outstanding.completed_count = 0;
  outstanding.ticket_completed.fill(false);
  for (uint32_t i = 0; i < outstanding.ticket_count; ++i) {
    outstanding.tickets[i] = pending.tickets[i];
  }

  if (pending.sequence_assigned_count > pending.records.size()) {
    return Status::Corruption("NoFDB queued sequence prefix exceeds batch");
  }
  if (trace_enabled) {
    sequence_begin_ns = NoFDBForegroundReadTraceNowNs();
  }
  if (pending.sequence_assigned_count < pending.records.size()) {
    const size_t assign_start = pending.sequence_assigned_count;
    const size_t assign_count = pending.records.size() - assign_start;
    const uint64_t first_sequence =
        AllocateOwnerWriteSequence(owner, assign_count);
    for (size_t i = 0; i < assign_count; ++i) {
      pending.records[assign_start + i].sequence = first_sequence + i;
      pending.tickets[assign_start + i]->sequence_ = first_sequence + i;
    }
    pending.sequence_assigned_count = pending.records.size();
  }
  if (trace_enabled) {
    sequence_end_ns = NoFDBForegroundReadTraceNowNs();
  }
  for (size_t i = 0; i < pending.records.size(); ++i) {
    if (pending.records[i].sequence == 0) {
      return Status::Corruption("NoFDB queued batch has unassigned sequence");
    }
  }

  RecordQueuedWALBatchDiagnostics(
      static_cast<uint32_t>(pending.records.size()), aligned_wal_size);

  if (trace_enabled) {
    wal_submit_begin_ns = NoFDBForegroundReadTraceNowNs();
  }
  status = outstanding.wal->SubmitForegroundOpBatch(
      pending.records.data(), static_cast<uint32_t>(pending.records.size()),
      owner_thread_id, &outstanding.wal_ticket);
  if (trace_enabled) {
    wal_submit_end_ns = NoFDBForegroundReadTraceNowNs();
  }
  if (!status.ok()) {
    return status;
  }

  if (trace_enabled) {
    memtable_apply_begin_ns = NoFDBForegroundReadTraceNowNs();
  }
  outstanding.mem_status = fg_ctx.memtable->ApplyBatch(
      WriteOptions(), pending.records.data(), pending.records.size());
  if (outstanding.mem_status.ok() && !pending.records.empty()) {
    owner->applied_sequence.store(pending.records.back().sequence,
                                  std::memory_order_release);
  }
  if (trace_enabled) {
    memtable_apply_end_ns = NoFDBForegroundReadTraceNowNs();
  }
  outstanding.submit_begin_ns = batch_submit_begin_ns;
  outstanding.wal_submit_end_ns = wal_submit_end_ns;
  if (trace_enabled) {
    const uint32_t batch_records =
        static_cast<uint32_t>(pending.records.size());
    for (NoFDBQueuedForegroundTicket* ticket : pending.tickets) {
      if (ticket == nullptr || !ticket->write_trace_snapshot_.enabled) {
        continue;
      }
      NoFDBForegroundWriteTrace& trace = ticket->write_trace_snapshot_;
      trace.batch_records = batch_records;
      trace.aligned_wal_bytes = aligned_wal_size;
      trace.batch_wait_us = NoFDBForegroundReadTraceDeltaUs(
          ticket->monitor_processing_ns_, batch_submit_begin_ns);
      trace.wal_size_us =
          NoFDBForegroundReadTraceDeltaUs(wal_size_begin_ns, wal_size_end_ns);
      trace.prepare_target_us =
          NoFDBForegroundReadTraceDeltaUs(prepare_begin_ns, prepare_end_ns);
      trace.sequence_assign_us =
          NoFDBForegroundReadTraceDeltaUs(sequence_begin_ns, sequence_end_ns);
      trace.wal_submit_us =
          NoFDBForegroundReadTraceDeltaUs(wal_submit_begin_ns,
                                          wal_submit_end_ns);
      trace.memtable_apply_us =
          NoFDBForegroundReadTraceDeltaUs(memtable_apply_begin_ns,
                                          memtable_apply_end_ns);
    }
  }
  fg_ctx.epoch_guard.Reset();
  state->outstanding.push_back(std::move(outstanding));
  pending.Reset();
  return Status::OK();
}

void NoFDBImpl::CompleteQueuedPendingBatch(
    QueuedForegroundWorkerState* state, const Status& status) {
  if (state == nullptr) {
    return;
  }
  for (NoFDBQueuedForegroundTicket* ticket : state->pending_write.tickets) {
    CompleteQueuedTicket(ticket, status);
  }
  state->pending_write.Reset();
}

Status NoFDBImpl::CurrentBackgroundError() const {
  if (!bg_error_.ok()) {
    return bg_error_;
  }
  if (background_service_ != nullptr) {
    Status service_status = background_service_->fatal_error();
    if (!service_status.ok()) {
      return service_status;
    }
  }
  return Status::OK();
}

bool NoFDBImpl::FailQueuedForegroundState(
    QueuedForegroundWorkerState* state, const Status& status) {
  if (state == nullptr || status.ok()) {
    return false;
  }

  bool progress = false;
  if (state->fatal_status.ok()) {
    state->fatal_status = status;
    progress = true;
  }

  if (!state->pending_write.empty()) {
    CompleteQueuedPendingBatch(state, status);
    progress = true;
  }

  for (QueuedForegroundOutstandingBatch& batch : state->outstanding) {
    for (uint32_t i = 0; i < batch.ticket_count; ++i) {
      if (!batch.ticket_completed[i] && batch.tickets[i] != nullptr) {
        CompleteQueuedTicket(batch.tickets[i], status);
        batch.ticket_completed[i] = true;
        progress = true;
      }
    }
  }
  if (!state->outstanding.empty()) {
    state->outstanding.clear();
    progress = true;
  }

  for (NoFDBQueuedForegroundTicket* ticket : state->read_outstanding) {
    if (ticket != nullptr) {
      CompleteQueuedTicket(ticket, status);
      progress = true;
    }
  }
  if (!state->read_outstanding.empty()) {
    state->read_outstanding.clear();
    progress = true;
  }

  if (state->deferred_ticket != nullptr) {
    CompleteQueuedTicket(state->deferred_ticket, status);
    state->deferred_ticket = nullptr;
    progress = true;
  }

  NoFDBQueuedForegroundTicket* ticket = nullptr;
  while (state->queue.Dequeue(&ticket)) {
    if (ticket != nullptr) {
      CompleteQueuedTicket(ticket, status);
      progress = true;
    }
  }
  return progress;
}

void NoFDBImpl::QueuedForegroundWorkerLoop(
    QueuedForegroundWorkerState* state) {
  if (state == nullptr) {
    return;
  }

  while (!state->stop.load(std::memory_order_acquire)) {
    Status background_status = CurrentBackgroundError();
    if (!background_status.ok()) {
      bool progress = FailQueuedForegroundState(state, background_status);
      if (!progress) {
        NoFDBForegroundCpuRelax();
      }
      continue;
    }
    bool progress = NoFDBConfig::wal_buffered_nvmeof_enabled
                        ? CompleteQueuedBufferedWALPages(state)
                        : CompleteQueuedForegroundBatches(state);
    progress = CompleteQueuedForegroundReads(state) || progress;
    progress = DrainQueuedForegroundBatch(state) || progress;
    if (!state->pending_write.empty()) {
      if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
        bool write_progress = false;
        Status status =
            ProcessQueuedForegroundBufferedWrites(state, &write_progress);
        if (status.ok()) {
          state->pending_write.backpressured = false;
          progress = write_progress || progress;
        } else if (status.IsBusy()) {
          state->pending_write.backpressured = true;
        } else {
          CompleteQueuedPendingBatch(state, status);
          progress = true;
        }
      } else {
        if (state->outstanding.size() <
            NoFDBConfig::foreground_queue_max_outstanding_batches) {
          Status status = SubmitQueuedForegroundBatch(state);
          if (status.ok()) {
            state->pending_write.backpressured = false;
            progress = true;
          } else if (status.IsBusy()) {
            state->pending_write.backpressured = true;
          } else {
            CompleteQueuedPendingBatch(state, status);
            progress = true;
          }
        }
      }
    }
    if (state->pending_write.empty()) {
      if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
        progress = MaybeSealIdleBufferedWALPage(state) || progress;
      }
      progress = SubmitNextQueuedForegroundRead(state) || progress;
    }
    if (!progress) {
      NoFDBForegroundCpuRelax();
    }
  }

  if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
    if (state->wal_buffer_active != nullptr) {
      Status status =
          SealActiveBufferedWALPage(state, NoFDBWALPageSealReason::kClose);
      if (!status.ok()) {
        state->fatal_status = status;
      }
    }
    while (!state->wal_buffer_sealed.empty() ||
           !state->wal_buffer_submitted.empty()) {
      if (!CompleteQueuedBufferedWALPages(state)) {
        NoFDBForegroundCpuRelax();
      }
      if (!state->fatal_status.ok()) {
        break;
      }
    }
  } else {
    while (!state->outstanding.empty()) {
      if (!CompleteQueuedForegroundBatches(state)) {
        NoFDBForegroundCpuRelax();
      }
    }
  }
  if (!state->pending_write.empty()) {
    CompleteQueuedPendingBatch(
        state, Status::Incomplete("NoFDB queued foreground worker stopped"));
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
