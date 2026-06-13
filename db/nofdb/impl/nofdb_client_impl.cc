#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/table/iterators/scan_iterator.h"
#include "db/nofdb/table/iterators/memtable_user_key_iterator.h"

#include <algorithm>
#include <utility>

namespace ROCKSDB_NAMESPACE {

struct NoFDBImpl::Writer {
  explicit Writer() : batch(nullptr), done(false){}
  Status status;
  WriteBatch* batch;
  bool done;
};

uint64_t NoFDBImpl::AllocateAsyncWriteSequence(
    AsyncWriteThreadState* state) {
  assert(state != nullptr);
  if (state->next_sequence == 0 ||
      state->next_sequence > state->sequence_limit) {
    const uint64_t block_size = NoFDBConfig::foreground_sequence_block_size;
    const uint64_t first = versions_->AllocateSequenceBlock(block_size);
    state->next_sequence = first;
    state->sequence_limit = first + block_size - 1;
  }
  return state->next_sequence++;
}

bool NoFDBImpl::HasSealedMemtableEpochs(uint8_t parallel_number) const {
  return !sealed_mem_epochs_[parallel_number].empty();
}

void NoFDBImpl::RefreshImmutableAlias(uint8_t parallel_number) {
  imm_[parallel_number] =
      sealed_mem_epochs_[parallel_number].empty()
          ? nullptr
          : sealed_mem_epochs_[parallel_number].front().memtable;
}

void NoFDBImpl::CaptureActiveWALRefsForMemEpoch(uint8_t parallel_number) {
  for (uint64_t i = 0; i < _nofdb_thread_num; ++i) {
    CaptureWALRefForMemEpoch(parallel_number,
                              foreground_wal_[parallel_number][i].load(
                                  std::memory_order_acquire));
  }
}

void NoFDBImpl::ReleaseWALRefs(std::vector<NoFDBWAL*>* wal_refs) {
  if (wal_refs == nullptr) {
    return;
  }
  for (NoFDBWAL* wal : *wal_refs) {
    if (wal != nullptr) {
      wal->Unref();
    }
  }
  wal_refs->clear();
}

Status NoFDBImpl::RotateDirectWALs(uint8_t parallel_number,
                                   uint64_t thread_id) {
  if (!wal_man_[parallel_number]->WALAvailable()) {
    return Status::Busy("NoFDB direct WAL epoch is unavailable");
  }
  CaptureActiveWALRefsForMemEpoch(parallel_number);
  Status status;
  const uint64_t version = versions_->LastSequence();
  for (uint64_t i = 0; i < _nofdb_thread_num; ++i) {
    NoFDBWAL* before_wal = wal_[parallel_number][i];
    status = wal_man_[parallel_number]->NewWAL(
        before_wal, &wal_[parallel_number][i], i, version);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("ERROR: direct WAL epoch rotation failed\n");
      return status;
    }
    PublishForegroundWAL(parallel_number, i, wal_[parallel_number][i]);
  }
  active_mem_wal_epoch_count_[parallel_number]++;
  next_wal_epoch_id_[parallel_number]++;
  (void)thread_id;
  return Status::OK();
}

Status NoFDBImpl::RotateDirectWALForThread(uint8_t parallel_number,
                                           uint64_t thread_id) {
  NoFDBWAL* before_wal =
      foreground_wal_[parallel_number][thread_id].load(
          std::memory_order_acquire);
  if (before_wal == nullptr) {
    return Status::InvalidArgument("NoFDB direct WAL target is null");
  }
  CaptureWALRefForMemEpoch(parallel_number, before_wal);
  NoFDBWAL* after_wal = nullptr;
  Status status = wal_man_[parallel_number]->NewThreadWAL(
      before_wal, &after_wal, thread_id, versions_->LastSequence());
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: direct per-thread WAL rotation failed\n");
    return status;
  }
  PublishForegroundWAL(parallel_number, thread_id, after_wal);
  active_mem_wal_epoch_count_[parallel_number]++;
  next_wal_epoch_id_[parallel_number]++;
  return Status::OK();
}

Status NoFDBImpl::SealActiveMemtableForDirectWrite(uint8_t parallel_number,
                                                   uint64_t thread_id) {
  if (sealed_mem_epochs_[parallel_number].size() >=
      NoFDBConfig::foreground_max_immutable_memtable_epochs) {
    return Status::Busy("NoFDB immutable Memtable epoch queue is full");
  }
  if (!wal_man_[parallel_number]->WALAvailable()) {
    return Status::Busy("NoFDB direct WAL epoch is unavailable for seal");
  }

  NoFDBForegroundEpoch* old_epoch =
      active_foreground_epoch_[parallel_number].load(
          std::memory_order_acquire);
  if (old_epoch != nullptr) {
    old_epoch->StopAccepting();
  }
  CaptureActiveWALRefsForMemEpoch(parallel_number);
  Status status;
  const uint64_t version = versions_->LastSequence();
  for (uint64_t i = 0; i < _nofdb_thread_num; ++i) {
    NoFDBWAL* before_wal = wal_[parallel_number][i];
    status = wal_man_[parallel_number]->NewWAL(
        before_wal, &wal_[parallel_number][i], i, version);
    if (!status.ok()) {
      if (old_epoch != nullptr) {
        old_epoch->StartAccepting();
      }
      NOFDB_LOG_ERROR("ERROR: WAL rotation during Memtable seal failed\n");
      return status;
    }
    PublishForegroundWAL(parallel_number, i, wal_[parallel_number][i]);
  }

  SealedMemtableEpoch sealed;
  sealed.memtable = mem_[parallel_number];
  sealed.mem_epoch_id = active_mem_epoch_id_[parallel_number];
  sealed.epoch_state = std::move(active_foreground_epoch_owner_[parallel_number]);
  sealed.protected_wals.swap(active_mem_wal_refs_[parallel_number]);
  sealed_mem_epochs_[parallel_number].push_back(std::move(sealed));
  RefreshImmutableAlias(parallel_number);

  mem_[parallel_number] =
      new NoFDBMemtable(options_, internal_comparator_, max_write_buffer_size_);
  mem_[parallel_number]->Ref();
  active_mem_epoch_id_[parallel_number] =
      next_mem_epoch_id_[parallel_number]++;
  active_foreground_epoch_owner_[parallel_number].reset(
      new NoFDBForegroundEpoch(mem_[parallel_number],
                               active_mem_epoch_id_[parallel_number]));
  PublishActiveForegroundEpoch(parallel_number);
  active_mem_wal_epoch_count_[parallel_number] = 1;
  next_wal_epoch_id_[parallel_number]++;
  (void)thread_id;
  return Status::OK();
}

Status NoFDBImpl::Put(const WriteOptions& options, const Slice& key,
                      const Slice& value, uint64_t thread_id) {
  if(NoFDBConfig::use_hotpoint_cache){
    std::string ret_key, ret_value;
    int ret = this->_hotpoint_cache->InsertCache(key.ToString(), value.ToString(), ret_key, ret_value);
    if (ret == HOTPOINT_INSERT_HOT_WITHOUT_HIT) {
      WriteBatch batch;
      batch.Put(key, value);
      return Write(options, &batch, thread_id);
    } else if (ret == HOTPOINT_INSERT_HOTHIT_WITHOUT_EVICTION) {
      return Status::OK();
    } else if (ret == HOTPOINT_INSERT_HOTHIT_WITH_EVICTION) {
      WriteBatch batch;
      if(ret_value == ""){
        batch.Delete(key);
      }else{
        batch.Put(ret_key, ret_value);
      }
      return Write(options, &batch, thread_id);
    }
  }else{
    WriteBatch batch;
    batch.Put(key, value);
    return Write(options, &batch, thread_id);
  }
}

Status NoFDBImpl::Put(const WriteOptions& options, const Slice& key,
                      const Slice& value) {
  return Put(options, key, value, 0);
}

Status NoFDBImpl::Get(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        PinnableSlice* value, std::string* timestamp) {
  std::string* val = new std::string;
  Status status = Get(options, key, val);
  *value = PinnableSlice(val);
  return status;
}

Status NoFDBImpl::Delete(const WriteOptions& options, const Slice& key,
                         uint64_t thread_id) {
  if(NoFDBConfig::use_hotpoint_cache){
    std::string ret_key, ret_value;
    int ret = this->_hotpoint_cache->InsertCache(key.ToString(), "", ret_key, ret_value);
    if (ret == HOTPOINT_INSERT_HOT_WITHOUT_HIT) {
      WriteBatch batch;
      batch.Delete(key);
      return Write(options, &batch, thread_id);
    } else if (ret == HOTPOINT_INSERT_HOTHIT_WITHOUT_EVICTION) {
      return Status::OK();
    } else if (ret == HOTPOINT_INSERT_HOTHIT_WITH_EVICTION) {
      WriteBatch batch;
      if(ret_value == ""){
        batch.Delete(key);
      }else{
        batch.Put(ret_key, ret_value);
      }
      return Write(options, &batch, thread_id);
    }
  }else{
    WriteBatch batch;
    batch.Delete(key);
    return Write(options, &batch, thread_id);
  }
}

Status NoFDBImpl::Delete(const WriteOptions& options, const Slice& key){
  return Delete(options, key, 0);
}

Status NoFDBImpl::MakeRoomForWrite(size_t size, uint64_t thread_id,
                                   uint8_t parallel_number,
                                   bool non_blocking_on_pending_refs) {
  //mutex_.AssertHeld();
  Status status;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before;
#endif
  while (true) {
    if (!bg_error_.ok()) {
      NOFDB_LOG_INFO("MakeRoomForWrite: backgroud_error\n");
      status = bg_error_;
      exit(0);
      return status;
    }
    if (!mem_[parallel_number]->ShouldScheduleFlush() && wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id)) {
      _bytes_in_direct_submit += size;
      return Status::OK();
    }
    if (non_blocking_on_pending_refs && mem_[parallel_number]->Getref() > 2) {
      return Status::Busy(
          "NoFDB async write must reap pending memtable refs before making room");
    }
    mem_[parallel_number]->Unref();
    _lock->unlock();
    mutex_.Lock();
    if (!mem_[parallel_number]->ShouldScheduleFlush() && wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id)) {
      goto end;
    }else if (imm_[parallel_number] != nullptr) {
      NOFDB_LOG_INFO("MakeRoomForWrite: wait for imm flush begin\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      before = clock_->NowMicros();
#endif
      bg_flush_work_finished_signal_.Wait();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      uint64_t elapsed = clock_->NowMicros() - before;
      put_wait_on_flush_.AddTiming(elapsed);
      NoFDBDiagnosticsRecordStage("nofdb_wait_flush_us", elapsed);
#endif
      NOFDB_LOG_INFO("MakeRoomForWrite: wait for imm flush end\n");
    } else if (!wal_man_[parallel_number]->WALAvailable()) {
      NOFDB_LOG_INFO("MakeRoomForWrite: wal space is null begin\n");
      NOFDB_LOG_DEBUG("DEBUG: out of WALs\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      before = clock_->NowMicros();
#endif
      bg_flush_work_finished_signal_.Wait();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      uint64_t elapsed = clock_->NowMicros() - before;
      put_wait_on_WAL_.AddTiming(elapsed);
      NoFDBDiagnosticsRecordStage("nofdb_wait_wal_us", elapsed);
#endif
      NOFDB_LOG_INFO("MakeRoomForWrite: wal space is null end\n");
    } else {
      _lock_imm_and_version_ref->lock();
      //_get_and_put_ref->lock();
      while(mem_[parallel_number]->Getref() > 1){
        port::AsmVolatilePause();
      }
      NOFDB_LOG_INFO("MakeRoomForWrite: change wal begin\n");
      NOFDB_LOG_INFO("MakeRoomForWrite: mem_[parallel_number]->ShouldScheduleFlush(): %u, wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id): %u\n",
                      mem_[parallel_number]->ShouldScheduleFlush(), wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id));
      for(uint64_t i = 0; i < _nofdb_thread_num; i++){
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        before = clock_->NowMicros();
#endif
        NoFDBWAL* wal_temp = wal_[parallel_number][i];
        status = wal_man_[parallel_number]->NewWAL(wal_temp, &wal_[parallel_number][i], i, versions_->LastSequence());
        NOFDB_LOG_INFO("MakeRoomForWrite: before wal_addr %p, after wal_addr %p\n", wal_temp, wal_man_[parallel_number]);
        if (!status.ok()) {
          NOFDB_LOG_ERROR("ERROR: Can not create WAL");
        }
      }
      NOFDB_LOG_INFO("MakeRoomForWrite: add new immemtable start\n");
      imm_[parallel_number] = mem_[parallel_number];
      NOFDB_LOG_INFO("MakeRoomForWrite: add new immemtable end\n");
      mem_[parallel_number] = new NoFDBMemtable(options_, internal_comparator_, max_write_buffer_size_);
      mem_[parallel_number]->Ref();
      _bytes_in_direct_submit = 0;
      //_get_and_put_ref->unlock();
      _lock_imm_and_version_ref->unlock();
      MaybeScheduleFlush(parallel_number);
      MaybeScheduleCompactionL0();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      uint64_t elapsed = clock_->NowMicros() - before;
      put_create_new_mem_.AddTiming(elapsed);
      NoFDBDiagnosticsRecordStage("nofdb_create_new_mem_us", elapsed);
#endif
      NOFDB_LOG_INFO("MakeRoomForWrite: change wal end\n");
    }
end:
    mem_[parallel_number]->Ref();
    _lock->lock();
    mutex_.Unlock();
  }
  return Status::OK();
}

Status NoFDBImpl::MakeRoomForDirectWrite(size_t aligned_wal_size,
                                         uint64_t thread_id,
                                         uint8_t parallel_number,
                                         bool non_blocking_on_pending_refs) {
  Status status;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before;
#endif
  while (true) {
    if (!bg_error_.ok()) {
      NOFDB_LOG_INFO("MakeRoomForDirectWrite: backgroud_error\n");
      return bg_error_;
    }
    const bool mem_has_room = !mem_[parallel_number]->ShouldScheduleFlush();
    const bool wal_has_room =
        wal_[parallel_number][thread_id]->SpaceLeftDirectAligned(
            aligned_wal_size);
    if (mem_has_room && wal_has_room) {
      return Status::OK();
    }
    if (non_blocking_on_pending_refs && mem_[parallel_number]->Getref() > 2) {
      return Status::Busy(
          "NoFDB async write must reap pending memtable refs before making room");
    }

    mem_[parallel_number]->Unref();
    _lock->unlock();
    mutex_.Lock();
    const auto restore_fast_path_ref_and_return = [&](const Status& s) {
      mem_[parallel_number]->Ref();
      _lock->lock();
      mutex_.Unlock();
      return s;
    };

    const bool locked_mem_has_room =
        !mem_[parallel_number]->ShouldScheduleFlush();
    const bool locked_wal_has_room =
        wal_[parallel_number][thread_id]->SpaceLeftDirectAligned(
            aligned_wal_size);
    if (locked_mem_has_room && locked_wal_has_room) {
      goto end;
    }

    if (!locked_wal_has_room && !wal_man_[parallel_number]->WALAvailable()) {
      status = wal_man_[parallel_number]->ResetOldWALs();
      if (!status.ok()) {
        return restore_fast_path_ref_and_return(status);
      }
    }

    if (!locked_mem_has_room ||
        (!locked_wal_has_room &&
         active_mem_wal_epoch_count_[parallel_number] >=
             NoFDBConfig::foreground_max_wal_epochs_per_memtable)) {
      if (non_blocking_on_pending_refs && mem_[parallel_number]->Getref() > 1) {
        return restore_fast_path_ref_and_return(Status::Busy(
            "NoFDB async write must reap pending memtable refs before seal"));
      }
      _lock_imm_and_version_ref->lock();
      while (mem_[parallel_number]->Getref() > 1) {
        port::AsmVolatilePause();
      }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      before = clock_->NowMicros();
#endif
      status = SealActiveMemtableForDirectWrite(parallel_number, thread_id);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      if (status.ok()) {
        uint64_t elapsed = clock_->NowMicros() - before;
        put_create_new_mem_.AddTiming(elapsed);
        NoFDBDiagnosticsRecordStage("nofdb_create_new_mem_us", elapsed);
      }
#endif
      _lock_imm_and_version_ref->unlock();
      if (!status.ok()) {
        NOFDB_LOG_INFO("MakeRoomForDirectWrite: wait for seal resources begin\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        before = clock_->NowMicros();
#endif
        MaybeScheduleFlush(parallel_number);
        bg_flush_work_finished_signal_.Wait();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        uint64_t elapsed = clock_->NowMicros() - before;
        put_wait_on_flush_.AddTiming(elapsed);
        NoFDBDiagnosticsRecordStage("nofdb_wait_flush_us", elapsed);
#endif
        NOFDB_LOG_INFO("MakeRoomForDirectWrite: wait for seal resources end\n");
      } else {
        MaybeScheduleFlush(parallel_number);
        MaybeScheduleCompactionL0();
      }
    } else if (!locked_wal_has_room) {
      status = RotateDirectWALs(parallel_number, thread_id);
      if (!status.ok()) {
        NOFDB_LOG_INFO("MakeRoomForDirectWrite: wal space is null begin\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        before = clock_->NowMicros();
#endif
        MaybeScheduleFlush(parallel_number);
        bg_flush_work_finished_signal_.Wait();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
        uint64_t elapsed = clock_->NowMicros() - before;
        put_wait_on_WAL_.AddTiming(elapsed);
        NoFDBDiagnosticsRecordStage("nofdb_wait_wal_us", elapsed);
#endif
        NOFDB_LOG_INFO("MakeRoomForDirectWrite: wal space is null end\n");
      }
    }
end:
    mem_[parallel_number]->Ref();
    _lock->lock();
    mutex_.Unlock();
  }
  return Status::OK();
}

Status NoFDBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
  return Write(options, updates, 0);
}

NoFDBImpl::AsyncWriteThreadState* NoFDBImpl::GetAsyncWriteThreadState(
    uint64_t thread_id) {
  if (thread_id >= _nofdb_thread_num ||
      thread_id >= async_write_threads_.size()) {
    return nullptr;
  }
  return async_write_threads_[thread_id].get();
}

Status NoFDBImpl::ValidateAsyncWriteThread(AsyncWriteThreadState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async write thread state");
  }
  const std::thread::id current_thread = std::this_thread::get_id();
  if (!state->owner_thread_set) {
    state->owner_thread = current_thread;
    state->owner_thread_set = true;
    return Status::OK();
  }
  if (state->owner_thread != current_thread) {
    return Status::InvalidArgument(
        "NoFDB async write ticket used from a different OS thread");
  }
  return Status::OK();
}

Status NoFDBImpl::AsyncWriteResult(
    const NoFDBAsyncWriteTicket& ticket) const {
  return ticket.wal_status_.ok() ? ticket.mem_status_ : ticket.wal_status_;
}

void NoFDBImpl::AdvanceAsyncWriteFrontier(AsyncWriteThreadState* state) {
  if (state == nullptr || state->frontier_poisoned) {
    return;
  }
  while (!state->frontier.empty()) {
    NoFDBAsyncWriteTicket* ticket = state->frontier.front();
    if (ticket == nullptr || !ticket->active_) {
      state->frontier.pop_front();
      continue;
    }
    if (!ticket->wal_ready_) {
      bool wal_ready = false;
      Status wal_status =
          ticket->wal_->CheckDirectForegroundAppend(&ticket->wal_ticket_,
                                                    &wal_ready);
      if (!wal_status.ok() && !wal_ready) {
        ticket->wal_status_ = wal_status;
        ticket->wal_ready_ = true;
      } else if (!wal_ready) {
        break;
      } else {
        ticket->wal_status_ = wal_status;
        ticket->wal_ready_ = true;
      }
    }
    ticket->completed_ = true;
    ticket->in_async_frontier_ = false;
    state->frontier.pop_front();
    Status result = AsyncWriteResult(*ticket);
    if (!result.ok()) {
      state->frontier_poisoned = true;
      state->frontier_status = result;
      break;
    }
  }
}

Status NoFDBImpl::SubmitAsyncPut(const WriteOptions& options, const Slice& key,
                                 const Slice& value, uint64_t thread_id,
                                 NoFDBAsyncWriteTicket* ticket) {
  if (ticket == nullptr || ticket->active_) {
    return Status::InvalidArgument("invalid NoFDB async write ticket");
  }
  if (!NoFDBConfig::wal_direct_foreground_batch || options.sync) {
    return Status::NotSupported(
        "NoFDB async put requires direct no-buffer foreground WAL");
  }
  if (thread_id >= _nofdb_thread_num) {
    return Status::InvalidArgument("invalid NoFDB async write thread id");
  }

  Status status;
  AsyncWriteThreadState* async_state = GetAsyncWriteThreadState(thread_id);
  status = ValidateAsyncWriteThread(async_state);
  if (!status.ok()) {
    return status;
  }
  if (async_state->frontier_poisoned) {
    return async_state->frontier_status.ok()
               ? Status::IOError("NoFDB async write frontier is poisoned")
               : async_state->frontier_status;
  }

  *ticket = NoFDBAsyncWriteTicket();
  const uint8_t striped_index =
      NoFDBConfig::lower_concurrency == 1
          ? 0
          : static_cast<uint8_t>(thread_id % NoFDBConfig::lower_concurrency);

  uint64_t aligned_wal_size = 0;
  NoFDBWAL* sizing_wal = foreground_wal_[striped_index][thread_id].load(
      std::memory_order_acquire);
  if (sizing_wal == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async put WAL target");
  }
  status = sizing_wal->CompactPutSpaceNeeded(key, value, &aligned_wal_size);
  if (!status.ok()) {
    return status;
  }

  DirectForegroundWriteContext fg_ctx;
  status = PrepareDirectForegroundPut(aligned_wal_size, thread_id,
                                      striped_index, &fg_ctx);
  if (!status.ok()) {
    return status;
  }
  if (fg_ctx.wal == nullptr || fg_ctx.memtable == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async put target");
  }

  const uint64_t sequence = AllocateAsyncWriteSequence(async_state);

  ticket->wal_ = fg_ctx.wal;
  ticket->memtable_ = fg_ctx.memtable;
  ticket->thread_id_ = thread_id;
  ticket->stripe_ = striped_index;
  ticket->pending_bytes_ = 0;
  ticket->mem_ref_held_ = false;
  ticket->mem_status_ = Status::OK();
  ticket->wal_status_ = Status::OK();

  bool wal_submitted = false;
  for (uint32_t attempt = 0; attempt < 2; ++attempt) {
    status = ticket->wal_->SubmitDirectForegroundPut(
        key, value, thread_id, sequence, &ticket->wal_ticket_);
    if (status.ok()) {
      wal_submitted = true;
      break;
    }
    if (!status.IsBusy() ||
        ticket->wal_->SpaceLeftDirectAligned(aligned_wal_size)) {
      break;
    }
    fg_ctx.epoch_guard.Reset();
    status = SlowPrepareDirectForegroundPut(aligned_wal_size, thread_id,
                                            striped_index, &fg_ctx);
    if (!status.ok()) {
      break;
    }
    ticket->wal_ = fg_ctx.wal;
    ticket->memtable_ = fg_ctx.memtable;
  }
  if (!wal_submitted) {
    if (status.ok()) {
      status = Status::Busy("NoFDB direct foreground WAL submit did not run");
    }
    *ticket = NoFDBAsyncWriteTicket();
    return status;
  }

  ticket->active_ = true;
  ticket->mem_status_ = fg_ctx.memtable->Put(options, key, value, sequence);
  if (!ticket->mem_status_.ok()) {
    NOFDB_LOG_ERROR("ERROR: memtable async put error: %s\n",
                    ticket->mem_status_.getState());
  }
  fg_ctx.epoch_guard.Reset();
  ticket->in_async_frontier_ = true;
  async_state->frontier.push_back(ticket);
  AdvanceAsyncWriteFrontier(async_state);
  return Status::OK();
}

Status NoFDBImpl::SubmitAsyncWrite(const WriteOptions& options,
                                   WriteBatch* updates, uint64_t thread_id,
                                   NoFDBAsyncWriteTicket* ticket) {
  if (ticket == nullptr || ticket->active_) {
    return Status::InvalidArgument("invalid NoFDB async write ticket");
  }
  if (updates == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async write batch");
  }
  if (!NoFDBConfig::wal_direct_foreground_batch || options.sync) {
    return Status::NotSupported(
        "NoFDB async write requires direct no-buffer foreground WAL");
  }
  if (thread_id >= _nofdb_thread_num) {
    return Status::InvalidArgument("invalid NoFDB async write thread id");
  }
  Status status;
  AsyncWriteThreadState* async_state = GetAsyncWriteThreadState(thread_id);
  status = ValidateAsyncWriteThread(async_state);
  if (!status.ok()) {
    return status;
  }
  if (async_state->frontier_poisoned) {
    return async_state->frontier_status.ok()
               ? Status::IOError("NoFDB async write frontier is poisoned")
               : async_state->frontier_status;
  }

  *ticket = NoFDBAsyncWriteTicket();

  _lock->lock();
  uint64_t last_sequence = versions_->LastSequence();
  WriteBatchInternal::SetSequence(updates, last_sequence + 1);
  versions_->SetLastSequence(last_sequence + WriteBatchInternal::Count(updates));
  uint8_t striped_index = writer_striper_;
  writer_striper_ = writer_striper_ + 1 == NoFDBConfig::lower_concurrency
                        ? 0
                        : writer_striper_ + 1;
  _lock_imm_and_version_ref->lock();
  assert(mem_[striped_index] != nullptr);
  mem_[striped_index]->Ref();
  _lock_imm_and_version_ref->unlock();

  Slice write_contents = WriteBatchInternal::Contents(updates);
  status = MakeRoomForWrite(write_contents.size(), thread_id, striped_index,
                            true);
  NoFDBMemtable* memtable = mem_[striped_index];
  NoFDBWAL* wal = wal_[striped_index][thread_id];
  _lock->unlock();

  if (!status.ok()) {
    if (memtable != nullptr) {
      memtable->Unref();
    }
    return status;
  }

  if (wal == nullptr || memtable == nullptr) {
    if (memtable != nullptr) {
      memtable->Unref();
    }
    this->_bytes_in_direct_submit.fetch_sub(write_contents.size());
    return Status::InvalidArgument("invalid NoFDB async write target");
  }

  ticket->wal_ = wal;
  ticket->memtable_ = memtable;
  ticket->thread_id_ = thread_id;
  ticket->stripe_ = striped_index;
  ticket->pending_bytes_ = write_contents.size();
  ticket->mem_ref_held_ = true;
  ticket->mem_status_ = Status::OK();
  ticket->wal_status_ = Status::OK();

  status = wal->SubmitDirectForegroundAppend(
      write_contents, thread_id, last_sequence + 1, &ticket->wal_ticket_);
  if (!status.ok()) {
    if (ticket->mem_ref_held_ && ticket->memtable_ != nullptr) {
      ticket->memtable_->Unref();
    }
    this->_bytes_in_direct_submit.fetch_sub(ticket->pending_bytes_);
    *ticket = NoFDBAsyncWriteTicket();
    return status;
  }

  ticket->active_ = true;
  ticket->mem_status_ = memtable->Write(options, updates);
  if (!ticket->mem_status_.ok()) {
    NOFDB_LOG_ERROR("ERROR: memtable async write error: %s\n",
                    ticket->mem_status_.getState());
  }
  ticket->in_async_frontier_ = true;
  async_state->frontier.push_back(ticket);
  AdvanceAsyncWriteFrontier(async_state);
  return Status::OK();
}

Status NoFDBImpl::CheckAsyncWrite(NoFDBAsyncWriteTicket* ticket, bool* ready) {
  if (ready == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async write ready pointer");
  }
  *ready = false;
  if (ticket == nullptr || !ticket->active_ || ticket->wal_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async write ticket");
  }
  AsyncWriteThreadState* async_state =
      GetAsyncWriteThreadState(ticket->thread_id_);
  Status status = ValidateAsyncWriteThread(async_state);
  if (!status.ok()) {
    return status;
  }
  if (async_state->frontier_poisoned && !ticket->completed_) {
    return async_state->frontier_status.ok()
               ? Status::IOError("NoFDB async write frontier is poisoned")
               : async_state->frontier_status;
  }
  AdvanceAsyncWriteFrontier(async_state);
  if (ticket->completed_) {
    *ready = true;
    return AsyncWriteResult(*ticket);
  }
  return Status::OK();
}

Status NoFDBImpl::WaitAsyncWrite(NoFDBAsyncWriteTicket* ticket) {
  if (ticket == nullptr || !ticket->active_ || ticket->wal_ == nullptr) {
    return Status::InvalidArgument("invalid NoFDB async write ticket");
  }
  AsyncWriteThreadState* async_state =
      GetAsyncWriteThreadState(ticket->thread_id_);
  Status status = ValidateAsyncWriteThread(async_state);
  if (!status.ok()) {
    return status;
  }
  while (!ticket->completed_) {
    if (async_state->frontier_poisoned) {
      return async_state->frontier_status.ok()
                 ? Status::IOError("NoFDB async write frontier is poisoned")
                 : async_state->frontier_status;
    }
    AdvanceAsyncWriteFrontier(async_state);
    if (ticket->completed_) {
      break;
    }
    PollAsyncWrite(ticket->thread_id_, 0);
  }
  return AsyncWriteResult(*ticket);
}

void NoFDBImpl::ReapAsyncWrite(NoFDBAsyncWriteTicket* ticket) {
  if (ticket == nullptr || !ticket->active_) {
    return;
  }
  if (!ticket->completed_) {
    bool ready = false;
    Status status = CheckAsyncWrite(ticket, &ready);
    if (!status.ok() && !ready) {
      return;
    }
    if (!ready) {
      return;
    }
  }
  if (ticket->wal_ != nullptr && ticket->wal_ticket_.Valid()) {
    ticket->wal_->ReapDirectForegroundAppend(&ticket->wal_ticket_);
  }
  if (ticket->pending_bytes_ > 0) {
    this->_bytes_in_direct_submit.fetch_sub(ticket->pending_bytes_);
  }
  if (ticket->mem_ref_held_ && ticket->memtable_ != nullptr) {
    ticket->memtable_->Unref();
  }
  *ticket = NoFDBAsyncWriteTicket();
}

uint32_t NoFDBImpl::PollAsyncWrite(uint64_t thread_id, uint32_t budget) {
  if (thread_id >= NoFDBConfig::nofdb_thread_num) {
    return 0;
  }
  uint32_t completed = 0;
  for (uint8_t stripe = 0; stripe < NoFDBConfig::lower_concurrency; ++stripe) {
    if (wal_[stripe][thread_id] != nullptr) {
      completed +=
          wal_[stripe][thread_id]->PollDirectForegroundAppend(thread_id, budget);
    }
  }
  AsyncWriteThreadState* async_state = GetAsyncWriteThreadState(thread_id);
  if (ValidateAsyncWriteThread(async_state).ok()) {
    AdvanceAsyncWriteFrontier(async_state);
  }
  return completed;
}

Status NoFDBImpl::Write(const WriteOptions& options, WriteBatch* updates,
                        uint64_t thread_id) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = clock_->NowMicros();
#endif
  Status status;

  Writer writer;
  writer.batch = updates;
  writer.done = false;
  WriteBatch* write_batch = updates;

  const bool use_direct_foreground_wal =
      NoFDBConfig::wal_direct_foreground_batch && !options.sync;

  if (use_direct_foreground_wal) {
    NoFDBAsyncWriteTicket async_ticket;
    status = SubmitAsyncWrite(options, write_batch, thread_id, &async_ticket);
    if (status.ok()) {
      status = WaitAsyncWrite(&async_ticket);
      ReapAsyncWrite(&async_ticket);
    }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t total_elapsed = clock_->NowMicros() - before;
    put_total_.AddTiming(total_elapsed);
    NoFDBDiagnosticsRecordStage("nofdb_put_total_us", total_elapsed);
#endif
    return status;
  }

  _lock->lock();
  uint64_t last_sequence = versions_->LastSequence();
  WriteBatchInternal::SetSequence(write_batch, last_sequence + 1);
  versions_->SetLastSequence(last_sequence + WriteBatchInternal::Count(write_batch));
  uint8_t striped_index = writer_striper_;
  writer_striper_ = writer_striper_ + 1 == NoFDBConfig::lower_concurrency ? 0 : writer_striper_ + 1;
  _lock_imm_and_version_ref->lock();
  assert(mem_[striped_index] != nullptr);
  mem_[striped_index]->Ref();
  _lock_imm_and_version_ref->unlock();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before_make_room = clock_->NowMicros();
#endif
  status = MakeRoomForWrite(updates == nullptr ? 0 : WriteBatchInternal::Contents(updates).size(), thread_id, striped_index);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  NoFDBDiagnosticsRecordStage("nofdb_make_room_us", clock_->NowMicros() - before_make_room);
#endif
  _lock->unlock();
  
  Slice write_contents = WriteBatchInternal::Contents(write_batch);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t before_wal = clock_->NowMicros();
#endif
    if (options.sync) {
      status = wal_[striped_index][thread_id]->Append(write_contents, thread_id,
                                                      last_sequence + 1, true);
    } else {
      status = wal_[striped_index][thread_id]->Append(write_contents, thread_id,
                                                      last_sequence + 1, false);
    }
    this->_bytes_in_direct_submit.fetch_sub(write_contents.size());
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t wal_elapsed = clock_->NowMicros() - before_wal;
    put_wal_.AddTiming(wal_elapsed);
    NoFDBDiagnosticsRecordStage("nofdb_put_wal_us", wal_elapsed);
#endif

#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t before_mem = clock_->NowMicros();
#endif
    assert(mem_[striped_index] != nullptr);
    if (status.ok()) {
      status = mem_[striped_index]->Write(options, write_batch);
      if (!status.ok()) {
        NOFDB_LOG_ERROR("ERROR: memtable error: %s\n", status.getState());
      }
    } else {
      NOFDB_LOG_ERROR("ERROR: WAL append error\n");
    }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t mem_elapsed = clock_->NowMicros() - before_mem;
    put_mem_.AddTiming(mem_elapsed);
    NoFDBDiagnosticsRecordStage("nofdb_put_mem_us", mem_elapsed);
#endif
  mem_[striped_index]->Unref();
#ifdef NOFDB_ENABLE_DIAGNOSTICS

  uint64_t total_elapsed = clock_->NowMicros() - before;
  put_total_.AddTiming(total_elapsed);
  NoFDBDiagnosticsRecordStage("nofdb_put_total_us", total_elapsed);
#endif
  return status;
}

Status NoFDBImpl::Get(const ReadOptions& options, const Slice& key, std::string* value) {
  if(NoFDBConfig::use_hotpoint_cache){
    int ret = this->_hotpoint_cache->Get(key.ToString(), *value);
    if (ret == HOTPOINT_FIND_VALUE) {
      return Status::OK();
    } else if (ret == HOTPOINT_DELETED) {
      value->clear();
      return Status::NotFound("Entry deleted");
    }
  }

  Status status;
  value->clear();
  std::vector<NoFDBMemtable*> memtables;
  //_get_and_put_ref->lock();
  _lock_imm_and_version_ref->lock();
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    memtables.push_back(mem_[i]);
    mem_[i]->Ref();
    for (const auto& epoch : sealed_mem_epochs_[i]) {
      if (epoch.memtable != nullptr) {
        memtables.push_back(epoch.memtable);
        epoch.memtable->Ref();
      }
    }
  }
  NoFDBVersion* current = versions_->current();
  current->Ref();
  LookupKey lkey(key, versions_->LastSequence());
  _lock_imm_and_version_ref->unlock();
  //_get_and_put_ref->unlock();

  {
    SequenceNumber seq;
    SequenceNumber seq_pot;
    bool found = false;
    std::string tmp;
    for (NoFDBMemtable* memtable : memtables) {
      if (memtable->Get(options, lkey, &tmp, &status, &seq_pot)) {
        if (!found) {
          found = true;
          seq = seq_pot;
          *value = tmp;
        } else if (seq_pot > seq) {
          seq = seq_pot;
          *value = tmp;
        }
      }
    }
    if (!found) {
      status = current->Get(options, lkey, value);
    }
  }

  for (NoFDBMemtable* memtable : memtables) {
    memtable->Unref();
  }
  _lock_imm_and_version_ref->lock();
  current->Unref();
  _lock_imm_and_version_ref->unlock();
  return status;
}

Iterator* NoFDBImpl::NewIterator(const ReadOptions& options, const Slice& target_key) {
  std::vector<NoFDBMemtable*> memtables;
  _lock_imm_and_version_ref->lock();
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    memtables.push_back(mem_[i]);
    mem_[i]->Ref();
  }
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    for (const auto& epoch : sealed_mem_epochs_[i]) {
      if (epoch.memtable != nullptr) {
        memtables.push_back(epoch.memtable);
        epoch.memtable->Ref();
      }
    }
  }
  NoFDBVersion* current = versions_->current();
  uint64_t last_sequence = versions_->LastSequence();
  LookupKey lkey(target_key, last_sequence);
  const Comparator* ucmp = versions_->icmp_.user_comparator();
  current->Ref();
  _lock_imm_and_version_ref->unlock();

  std::vector<Iterator*> memtable_iterators;
  for (auto* mem : memtables) {
    mem->_mutex.Lock();
    InternalIterator* iter = mem->NewIterator(options);
    Iterator* mem_user_iter = new MemComparatorWrapper(iter, mem, ucmp);
    memtable_iterators.push_back(mem_user_iter);
  }

  std::vector<Iterator*> sst_iters;
  current->GetIterator(options, sst_iters, lkey);

  std::vector<Iterator*> all_iters;
  all_iters.reserve(memtable_iterators.size() + sst_iters.size());
  all_iters.insert(all_iters.end(), memtable_iterators.begin(), memtable_iterators.end());
  all_iters.insert(all_iters.end(), sst_iters.begin(), sst_iters.end());
  Iterator* merged_iter = ScanNewMergingIterator(&versions_->icmp_, all_iters.data(), static_cast<int>(all_iters.size()), memtable_iterators.size(), last_sequence);
  //_lock_imm_and_version_ref->lock();
  current->Unref();
  //_lock_imm_and_version_ref->unlock();
  return merged_iter;
}

}  // namespace ROCKSDB_NAMESPACE
