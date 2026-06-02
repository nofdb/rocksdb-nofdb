#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/table/iterators/scan_iterator.h"
#include "db/nofdb/table/iterators/memtable_user_key_iterator.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBImpl::Writer {
  explicit Writer() : batch(nullptr), done(false){}
  Status status;
  WriteBatch* batch;
  bool done;
};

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

Status NoFDBImpl::MakeRoomForWrite(size_t size, uint64_t thread_id, uint8_t parallel_number) {
  //mutex_.AssertHeld();
  Status status;
  bool allow_delay = false;
  uint64_t before;
  while (true) {
    if (!bg_error_.ok()) {
      NOFDB_LOG_INFO("MakeRoomForWrite: backgroud_error\n");
      status = bg_error_;
      exit(0);
      return status;
    }
    if (allow_delay && versions_->NumLevelZones(0) > NoFDBConfig::L0_slow_down) {
      mem_[parallel_number]->Unref();
      NOFDB_LOG_INFO("MakeRoomForWrite: wait l0 start\n");
      before = clock_->NowMicros();
      env_->SleepForMicroseconds(1000);
      allow_delay = false;
      put_slowdown_.AddTiming(clock_->NowMicros() - before);
      NOFDB_LOG_INFO("MakeRoomForWrite: wait l0 end\n");
      _lock_imm_and_version_ref->lock();
      mem_[parallel_number]->Ref();
      _lock_imm_and_version_ref->unlock();
    } else if (!mem_[parallel_number]->ShouldScheduleFlush() && wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id)) {
      _bytes_in_direct_submit += size;
      return Status::OK();
    }
    mem_[parallel_number]->Unref();
    _lock->unlock();
    mutex_.Lock();
    if (!mem_[parallel_number]->ShouldScheduleFlush() && wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id)) {
      goto end;
    }else if (imm_[parallel_number] != nullptr) {
      NOFDB_LOG_INFO("MakeRoomForWrite: wait for imm flush begin\n");
      before = clock_->NowMicros();
      bg_flush_work_finished_signal_.Wait();
      put_wait_on_flush_.AddTiming(clock_->NowMicros() - before);
      NOFDB_LOG_INFO("MakeRoomForWrite: wait for imm flush end\n");
    } else if (!wal_man_[parallel_number]->WALAvailable()) {
      NOFDB_LOG_INFO("MakeRoomForWrite: wal space is null begin\n");
      NOFDB_LOG_DEBUG("DEBUG: out of WALs\n");
      before = clock_->NowMicros();
      bg_flush_work_finished_signal_.Wait();
      put_wait_on_WAL_.AddTiming(clock_->NowMicros() - before);
      NOFDB_LOG_INFO("MakeRoomForWrite: wal space is null end\n");
    } else {
      _lock_imm_and_version_ref->lock();
      //_get_and_put_ref->lock();
      while(mem_[parallel_number]->Getref() > 1){
        usleep(1);
      }
      NOFDB_LOG_INFO("MakeRoomForWrite: change wal begin\n");
      NOFDB_LOG_INFO("MakeRoomForWrite: mem_[parallel_number]->ShouldScheduleFlush(): %u, wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id): %u\n",
                      mem_[parallel_number]->ShouldScheduleFlush(), wal_[parallel_number][thread_id]->SpaceLeft(size + _bytes_in_direct_submit, thread_id));
      for(uint64_t i = 0; i < _nofdb_thread_num; i++){
        before = clock_->NowMicros();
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
      put_create_new_mem_.AddTiming(clock_->NowMicros() - before);
      NOFDB_LOG_INFO("MakeRoomForWrite: change wal end\n");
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

Status NoFDBImpl::Write(const WriteOptions& options, WriteBatch* updates,
                        uint64_t thread_id) {
  uint64_t before = clock_->NowMicros();
  Status status;

  Writer writer;
  writer.batch = updates;
  writer.done = false;
  WriteBatch* write_batch = updates;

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
  status = MakeRoomForWrite(updates == nullptr ? 0 : WriteBatchInternal::Contents(updates).size(), thread_id, striped_index);
  _lock->unlock();
  
  uint64_t before_wal = clock_->NowMicros();
  if (options.sync) {
    status = wal_[striped_index][thread_id]->Append(WriteBatchInternal::Contents(write_batch), thread_id, last_sequence + 1, true);
  } else {
    status = wal_[striped_index][thread_id]->Append(WriteBatchInternal::Contents(write_batch), thread_id, last_sequence + 1, false);
  }
  this->_bytes_in_direct_submit.fetch_sub(WriteBatchInternal::Contents(write_batch).size());
  put_wal_.AddTiming(clock_->NowMicros() - before_wal);

  uint64_t before_mem = clock_->NowMicros();
  assert(mem_[striped_index] != nullptr);
  if (status.ok()) {
    status = mem_[striped_index]->Write(options, write_batch);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("ERROR: memtable error: %s\n", status.getState());
    }
  } else {
    NOFDB_LOG_ERROR("ERROR: WAL append error\n");
  }
  mem_[striped_index]->Unref();
  put_mem_.AddTiming(clock_->NowMicros() - before_mem);

  put_total_.AddTiming(clock_->NowMicros() - before);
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
  std::vector<NoFDBMemtable*> mem;
  std::vector<NoFDBMemtable*> imm;
  //_get_and_put_ref->lock();
  _lock_imm_and_version_ref->lock();
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    mem.push_back(mem_[i]);
    imm.push_back(imm_[i]);
    mem[i]->Ref();
    if (imm[i] != nullptr){
      imm[i]->Ref();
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
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      if (mem[i]->Get(options, lkey, &tmp, &status, &seq_pot)) {
        if (!found) {
          found = true;
          seq = seq_pot;
          *value = tmp;
        } else if (seq_pot > seq) {
          seq = seq_pot;
          *value = tmp;
        }
      } else if (imm[i] != nullptr &&
                 imm[i]->Get(options, lkey, &tmp, &status, &seq_pot)) {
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

  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    mem[i]->Unref();
    if (imm[i] != nullptr){
      imm[i]->Unref();
    }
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
    if (imm_[i] != nullptr){
      memtables.push_back(imm_[i]);
      imm_[i]->Ref();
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
