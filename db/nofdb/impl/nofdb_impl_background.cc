#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <numeric>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/nofdb/index/nofdb_compaction.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_set.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/table/nofdb_table_cache.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/write_batch_internal.h"

#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/transaction_log.h"
#include "rocksdb/write_batch.h"
#include "rocksdb/write_buffer_manager.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// TRACE: Flush Mem -> L0
Status NoFDBImpl::FlushL0SSTables(std::vector<SSMetaData>& metas,
                                  uint8_t parallel_number,
                                  NoFDBMemtable* memtable) {
  return ss_manager_->FlushMemTable(memtable, metas, parallel_number, env_);
}

Status NoFDBImpl::FlushL0SSTables(
    std::vector<SSMetaData>& metas, uint8_t parallel_number,
    NoFDBMemtable* memtable, const InternalKeyComparator* icmp,
    std::vector<SSTableIndexCompressed*>& iterators) {
  return ss_manager_->FlushMemTable(memtable, metas, parallel_number, env_,
                                    icmp, iterators);
}

Status NoFDBImpl::CompactMemtable(uint8_t parallel_number) {
  NOFDB_LOG_INFO("CompactMemtable start\n");
  NOFDB_LOG_INFO("CompactMemtable wati for mutex_\n");
  mutex_.AssertHeld();
  assert(HasSealedMemtableEpochs(parallel_number));
  RefreshImmutableAlias(parallel_number);
  NoFDBForegroundEpoch* flush_epoch_state =
      sealed_mem_epochs_[parallel_number].front().epoch_state.get();
  if (flush_epoch_state != nullptr) {
    mutex_.Unlock();
    flush_epoch_state->WaitUntilDrained();
    mutex_.Lock();
    assert(HasSealedMemtableEpochs(parallel_number));
    RefreshImmutableAlias(parallel_number);
  }
  NoFDBMemtable* flush_mem = imm_[parallel_number];
  assert(flush_mem != nullptr);
  // Wait till there is space to flush (* 1.2 leaves buffer space for
  // serialisation)
  while (flush_mem->GetInternalSize() * 1.2 >
         ss_manager_->SpaceRemainingInBytesL0(parallel_number)) {
    // Maybe there is no peer yet?, try to create one.
    MaybeScheduleCompactionL0(true);
    NOFDB_LOG_DEBUG(
        "Flush: waiting for peer thread, can not flush: memtable %f Mb "
        "approaches available %f Mb \n",
        (float)flush_mem->GetInternalSize() / 1024. / 1024.,
        (float)ss_manager_->SpaceRemainingInBytesL0(parallel_number) / 1024. / 1024.);
    bg_work_l0_finished_signal_.Wait();
  }
  assert(bg_flush_scheduled_[parallel_number]);

  uint64_t before = 0;
  Status status = Status::OK();

  NOFDB_LOG_INFO("CompactMemtable flush and set new version start\n");
  // Flush and set new version
  {
    // Unlike LN/L0 compactions we need no refs to current index (we simply do
    // not care)
    before = NOFDB_DIAG_TIME_START(clock_);
    mutex_.Unlock();
    // Flush memtable and generate "N" new SSTables (metadata still needs to be
    // transformed)
    std::vector<SSMetaData> metas;
    // TRACE: Flush
    std::vector<SSTableIndexCompressed*> iterators;
    if(NoFDBConfig::insert_cache_while_create_new_sstable){
      status = FlushL0SSTables(metas, parallel_number, flush_mem,
                               &this->versions_->icmp_, iterators);
    }else{
      status = FlushL0SSTables(metas, parallel_number, flush_mem);
    }
    NOFDB_LOG_INFO("CompactMemtable wati for mutex_\n");
    mutex_.Lock();
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_flush_memtable_counter_, clock_, before);
    if (!status.ok()) {
      bg_error_ = status;
      NOFDB_LOG_ERROR("ERROR: Flush: Can not flush memtable to storage\n");
    }

    if (status.ok() && metas.size() > 0) {
      NOFDB_LOG_INFO("CompactMemtable meta_size: %lu\n", metas.size());
      before = NOFDB_DIAG_TIME_START(clock_);
      NoFDBVersionEdit edit;
      uint64_t l0_number = versions_->NewSSNumberL0();
      // Auto-correct all SSTables to get unique monotic numbers

      if(NoFDBConfig::use_index_cache && NoFDBConfig::insert_cache_while_create_new_sstable){
        if(iterators.size() != metas.size()){
          NOFDB_LOG_ERROR("ERROR: CompactMemtable: iterators.size() != metas.size()\n");
        }
        uint64_t index_num = 0;
        for (auto& meta : metas) {
          if (meta.LBAInfo.lba_offset_ > 0) {
            meta.version_no = versions_->NewSSNumber();
            meta.L0.version_no = l0_number;
            this->versions_->_index_cache->InsertCache(meta, iterators[index_num++]);
            edit.AddSSDefinition(0, meta);
          }
        }
      }else{
        for (auto& meta : metas) {
          if (meta.LBAInfo.lba_offset_ > 0) {
            meta.version_no = versions_->NewSSNumber();
            meta.L0.version_no = l0_number;
            edit.AddSSDefinition(0 /*level*/, meta);
          }
        }
      }
      if(NoFDBConfig::use_global_index_cache && NoFDBConfig::insert_cache_while_create_new_sstable){
        uint64_t index_num = iterators.size();
        for(uint64_t i = 0; i < index_num; i++){
          this->versions_->_global_index_cache->InsertCache(iterators[i]);
        }
      }else if(NoFDBConfig::use_flatmap_cache && NoFDBConfig::insert_cache_while_create_new_sstable){
        uint64_t index_num = iterators.size();
        for(uint64_t i = 0; i < index_num; i++){
          this->versions_->_flatmap_cache->InsertCache(iterators[i]);
        }
      }

      status = versions_->LogAndApply(&edit, _lock_imm_and_version_ref);
      NOFDB_DIAG_ADD_TIMING_SINCE(flush_update_version_counter_, clock_, before);
      if (!status.ok()) {
        bg_error_ = status;
        NOFDB_LOG_ERROR("ERROR: Flush: Can not alter version structure\n");
      }
    }
    NOFDB_LOG_INFO("CompactMemtable wati for _lock_imm_and_version_ref\n");
    _lock_imm_and_version_ref->lock();
    SealedMemtableEpoch flushed_epoch =
        std::move(sealed_mem_epochs_[parallel_number].front());
    sealed_mem_epochs_[parallel_number].pop_front();
    RefreshImmutableAlias(parallel_number);
    _lock_imm_and_version_ref->unlock();
    if (flushed_epoch.memtable != nullptr) {
      flushed_epoch.memtable->Unref();
    }
    ReleaseWALRefs(&flushed_epoch.protected_wals);
  }
  NOFDB_LOG_INFO("CompactMemtable flush and set new version end\n");

  NOFDB_LOG_INFO("CompactMemtable reset wals start\n");
  // Reset WALs
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    status = wal_man_[parallel_number]->ResetOldWALs();
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_reset_wal_counter_, clock_, before);
    if (!status.ok()) {
      bg_error_ = status;
      NOFDB_LOG_ERROR("ERROR: Flush: WALs could not be reset\n");
    }
  }
  NOFDB_LOG_INFO("CompactMemtable reset wals end\n");
  NOFDB_LOG_INFO("CompactMemtable end\n");
  return status;
}

// TRACE: Flush
void NoFDBImpl::BackgroundFlush(uint8_t parallel_number) {
  NOFDB_LOG_INFO("BackgroundFlush start\n");
  NOFDB_LOG_INFO("BackgroundFlus wati for mutex_\n");
  mutex_.AssertHeld();
  Status s;

  // It is possible that a flush is scheduled because there are no WALs left,
  // but there is no immutable table. Only reset WAL in this case.
  if (HasSealedMemtableEpochs(parallel_number)) {
    // TRACE: Flush
    s = CompactMemtable(parallel_number);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Flush: Can not flush memtable\n");
    }
  } else if (!wal_man_[parallel_number]->WALAvailable()) {
    NOFDB_LOG_INFO("BG operation: Resetting WALs to make space\n");
    uint64_t before = NOFDB_DIAG_TIME_START(clock_);
    s = wal_man_[parallel_number]->ResetOldWALs();
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_reset_wal_counter_, clock_, before);
    NOFDB_LOG_INFO("BG operation: Reset WALs to make space\n");
  } else {
    NOFDB_LOG_ERROR(
        "ERROR: Flush: No immutable table to flush or WAL to reset\n");
  }
}

void NoFDBImpl::BackgroundFlushCall(uint8_t parallel_number) {
  NOFDB_LOG_INFO("BackgroundFlushCall start\n");
  MutexLock l(&mutex_);
  assert(bg_flush_scheduled_[parallel_number]);
  // Hack to ensure that during a WAL test we do NOT test bg operations.
#ifdef DISABLE_BACKGROUND_OPS
  wal_man_[parallel_number]->ResetOldWALs(&mutex_);
#ifndef DISABLE_BACKGROUND_OPS_AND_RESETS
  bg_flush_work_finished_signal_.SignalAll();
#endif
  return;
#endif
  // TODO: how to deal with bg_error?
  if (!bg_error_.ok()) {
  } else {
    NOFDB_LOG_INFO("BG operation: Flush started\n");
    uint64_t before = NOFDB_DIAG_TIME_START(clock_);
    BackgroundFlush(parallel_number);
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_total_counter_, clock_, before);
    NOFDB_LOG_INFO("BG operation: Flush completed\n");
  }
  bg_flush_scheduled_[parallel_number] = false;
  forced_schedule_ = false;
  // Bg operations can cascade, but shutdown if ordered
  if (!shutdown_) {
    MaybeScheduleFlush(parallel_number);
    MaybeScheduleCompactionL0();
    MaybeScheduleCompaction(false);
  }
  // Only signal all threads that can wait for a flush.
  bg_flush_work_finished_signal_.SignalAll();
}

void NoFDBImpl::BGFlushWork(void* data) {
  NOFDB_LOG_INFO("BGFlushWork start\n");
  FlushData* flush_data = reinterpret_cast<FlushData*>(data);
  flush_data->db_->BackgroundFlushCall(flush_data->parallel_number_);
  // Flush data is generated by schedule, but not managed.
  delete flush_data;
  NOFDB_LOG_INFO("MaybeScheduleFlush schedule end\n");
}

void NoFDBImpl::MaybeScheduleFlush(uint8_t parallel_number) {
  NOFDB_LOG_INFO("MaybeScheduleFlush start\n");
  NOFDB_LOG_INFO("MaybeScheduleFlush wati for mutex_\n");
  mutex_.AssertHeld();
  // No duplicate or unnecessary flushes
  if (bg_flush_scheduled_[parallel_number]) {
    NOFDB_LOG_INFO("MaybeScheduleFlush end\n");
    return;
  } else if ((!HasSealedMemtableEpochs(parallel_number) &&
              wal_man_[parallel_number]->WALAvailable())) {
    NOFDB_LOG_INFO("MaybeScheduleFlush end\n");
    return;
  }
  bg_flush_scheduled_[parallel_number] = true;
  // ! cleanup in callee !
  FlushData* dat = new FlushData(this, parallel_number);
  env_->Schedule(&NoFDBImpl::BGFlushWork, dat, rocksdb::Env::HIGH);
  NOFDB_LOG_INFO("MaybeScheduleFlush end to schedule\n");
}

// TRACE: Compaction Delete L0
Status NoFDBImpl::RemoveObsoleteZonesL0() {
  NOFDB_LOG_INFO("RemoveObsoleteZonesL0 wati for mutex_\n");
  mutex_.AssertHeld();
  Status s = versions_->ReclaimStaleSSTablesL0(&mutex_, &bg_work_l0_finished_signal_, _lock_imm_and_version_ref);
  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: Reclaiming L0 zones \n");
  }
  return s;
}

void NoFDBImpl::BackgroundCompactionL0Call() {
  NOFDB_LOG_INFO("BackgroundCompactionL0Call start\n");
  MutexLock l(&mutex_);
  assert(bg_compaction_l0_scheduled_);
  // TODO: how to deal with bg_error_?
  if (!bg_error_.ok()) {
  } else {
    NOFDB_LOG_INFO("BG operation: L0 compaction started\n");
    uint64_t before = NOFDB_DIAG_TIME_START(clock_);
    BackgroundCompactionL0();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_L0_total_, clock_, before);
    NOFDB_LOG_INFO("BG operation: L0 compaction finished\n");
  }
  bg_compaction_l0_scheduled_ = false;
  // TODO: investigate if all three signals are needed.
  bg_work_l0_finished_signal_.SignalAll();
  bg_compaction_signal_.SignalAll();
  //bg_work_finished_signal_.SignalAll();
  //bg_flush_work_finished_signal_.SignalAll();
  // Background orders can cascade, but shutdown if ordered
  if (!shutdown_) {
    MaybeScheduleCompactionL0();
    MaybeScheduleCompaction(false);
  }
  NOFDB_LOG_INFO("BackgroundCompactionL0Call end\n");
}

// TRACE: Compaction L0
void NoFDBImpl::BackgroundCompactionL0() {
  NOFDB_LOG_INFO("BackgroundCompactionL0 start\n");
  NOFDB_LOG_INFO("BackgroundCompactionL0 wati for mutex_\n");
  mutex_.AssertHeld();
  // We do not need a compaction in L0, return.
  if (!versions_->NeedsL0Compaction()) {
    return;
  }

  Status s;
  uint64_t before = 0;

  // It is possible that we only need deletes (and not compaction)
  // This happens when a lot of readers or threads kept references to the MVCC (hence we could not delete)
  if (versions_->OnlyNeedDeletes(0 /*level*/)) {
    // TODO: we should probably wait a while instead of spamming reset requests.
    // Then probably all clients are done with their reads on old versions.
    before = NOFDB_DIAG_TIME_START(clock_);
    // TRACE: Compaction Delete L0
    s = RemoveObsoleteZonesL0();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_reset_L0_counter_, clock_, before);
    if (!s.ok()) {
      bg_error_ = s;
      NOFDB_LOG_ERROR("ERROR: L0 compaction: Can not reclaim L0 zones\n");
    }
    NOFDB_LOG_DEBUG("BG Operation: L0 only reclaimed\n");
    return;
  }

  // Compact L0 to storage and prepare version
  NoFDBVersion* current = versions_->current();
  NoFDBVersionEdit edit;
  bool trivial = false;
  {
    // Pick compaction
    before = NOFDB_DIAG_TIME_START(clock_);
    NoFDBCompaction* c = versions_->PickCompaction(0, reserved_comp_, 0);
    // Can not do this compaction while the other BG uses the same tables
    while(/*(reserve_claimed_ != 0 && reserve_claimed_ != -1) || */c->HasOverlapWithOtherCompaction(reserved_comp_, 0)) {
      NOFDB_LOG_DEBUG(
          "BG Operation: L0 compaction: Overlap with LN write %u %u\n",
          (reserve_claimed_ != 0 && reserve_claimed_ != -1),
          c->HasOverlapWithOtherCompaction(reserved_comp_, 0));
      delete c;
      reserve_claimed_ = reserve_claimed_ == -1 ? 0 : reserve_claimed_;
      uint64_t before_wait = NOFDB_DIAG_TIME_START(clock_);
      bg_compaction_signal_.Wait();
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_wait_compaction_, clock_, before_wait);
      current = versions_->current();
      c = versions_->PickCompaction(0, reserved_comp_, 0);
    }
    reserve_claimed_ = reserve_claimed_ == 0 ? -1 : reserve_claimed_;
    // TRACE: Compaction L0 get metadata
    c->GetCompactionTargets(&reserved_comp_[0]);
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_pick_compaction_, clock_, before);

    // Do compaction
    before = NOFDB_DIAG_TIME_START(clock_);
    //_lock_imm_and_version_ref->lock();
    current->Ref();
    //_lock_imm_and_version_ref->unlock();
    trivial = c->IsTrivialMove();
    mutex_.Unlock();
    c->MarkCompactedTablesAsDead(&edit);
    if (trivial) {
      NOFDB_LOG_INFO("BG Operation: Starting L0 Trivial move\n");
      // TRACE: Compaction L0 Copy SSTable
      s = c->DoTrivialMove(&edit);
      NOFDB_LOG_INFO("BG Operation: Finished L0 Trivial move\n");
    } else {
      NOFDB_LOG_INFO("BG Operation: Starting L0 Non-trivial compaction\n");
      // TRACE: Compaction L0
      NOFDB_LOG_INFO("BackgroundCompactionL0 DoCompaction start\n");
      s = c->DoCompaction(&edit);
      NOFDB_LOG_INFO("BackgroundCompactionL0 DoCompaction end\n");
      // Compaction perf counters
      NOFDB_DIAG_ONLY({
        compaction_setup_perf_counter_ += c->GetCompactionSetupPerfCounter();
        compaction_k_merge_perf_counter_ += c->GetCompactionKMergePerfCounter();
        compaction_flush_perf_counter_ += c->GetCompactionFlushPerfCounter();
        compaction_breakdown_perf_counter_ +=
            c->GetCompactionBreakdownPerfCounter();
      });
      NOFDB_LOG_INFO("BG Operation: Finished L0 Non-trivial compaction\n");
    }
    // Note if this delete is somehow not reached, a stale version will remain
    // in memory for the rest of this session (memory leak).
    delete c;
    NOFDB_LOG_INFO("BackgroundCompactionL0 wati for mutex_\n");
    mutex_.Lock();
    if (trivial) {
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_trivial_, clock_, before);
    } else {
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_, clock_, before);
    }
    //_lock_imm_and_version_ref->lock();
    current->Unref();
    //_lock_imm_and_version_ref->unlock();

    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction L0: Could not compact\n");
      reserved_comp_[0].clear();
      bg_error_ = s;
      return;
    }
  }

  NOFDB_LOG_INFO("BackgroundCompactionL0 LogAndApply start\n");
  // Apply version
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    NOFDB_LOG_INFO("BackgroundCompactionL0 LogAndApply start\n");
    s = versions_->LogAndApply(&edit, _lock_imm_and_version_ref);
    NOFDB_LOG_INFO("BackgroundCompactionL0 LogAndApply end\n");
    reserved_comp_[0].clear();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_version_edit_, clock_, before);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction L0: Could not apply to version\n");
      bg_error_ = s;
      return;
    }
    // Diag
    compactions_[0 /*level*/]++;
  }
  NOFDB_LOG_INFO("BackgroundCompactionL0 LogAndApply end\n");

  NOFDB_LOG_INFO("BackgroundCompactionL0 RemoveObsoleteZonesL0 start\n");
  // Reset L0 zones
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    s = RemoveObsoleteZonesL0();
    s = RemoveObsoleteZonesLN();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_reset_L0_counter_, clock_, before);
    if(trivial){
      NOFDB_LOG_INFO("Simple move block from %lu to %lu\n", 0, 1);
      this->ss_manager_->GetSSTableAllocator()->MoveBlankBlock(0, 1);
    }
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction L0: Resetting L0 Zones\n");
      bg_error_ = s;
      return;
    }
  }

  NOFDB_LOG_INFO("BackgroundCompactionL0 RemoveObsoleteZonesL0 end\n");
  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: Compaction L0: error in flow control of %s:%s \n",
                    __FILE__, __func__);
    bg_error_ = s;
  }
  NOFDB_LOG_INFO("BackgroundCompactionL0 end\n");
}

void NoFDBImpl::MaybeScheduleCompactionL0(bool force) {
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 start\n");
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 wati for mutex_\n");
  mutex_.AssertHeld();
  // No duplicate scheduling or unnecessary scheduling
  if (!bg_error_.ok()) {
    NOFDB_LOG_INFO("MaybeScheduleCompactionL0 end to error\n");
    return;
  } else if (bg_compaction_l0_scheduled_) {
    NOFDB_LOG_INFO("MaybeScheduleCompactionL0 end to continue\n");
    return;
  } else if (!force && !versions_->NeedsL0Compaction()) {
    NOFDB_LOG_INFO("MaybeScheduleCompactionL0 end\n");
    return;
  }
  bg_compaction_l0_scheduled_ = true;
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 begin %lu %lu\n", this->ss_manager_->GetSSTableAllocator()->GetSpaceAvailableInFiles(1), (size_t)(NoFDBConfig::level_sstable_max_count[1] - (size_t)(NoFDBConfig::level_sstable_max_count[1] / NoFDBConfig::reserve_space_multiplier[1])));
  while(this->ss_manager_->GetSSTableAllocator()->GetSpaceAvailableInFiles(1) <= (size_t)(NoFDBConfig::level_sstable_max_count[1] - (size_t)(NoFDBConfig::level_sstable_max_count[1] / NoFDBConfig::reserve_space_multiplier[1]))){
    while(this->GetLNCompactionNumber() != -1){
      MaybeScheduleCompaction(true);
    }
    NOFDB_LOG_INFO("MaybeScheduleCompactionL0 middle %lu %lu\n", this->ss_manager_->GetSSTableAllocator()->GetSpaceAvailableInFiles(1), (size_t)(NoFDBConfig::level_sstable_max_count[1] - (size_t)(NoFDBConfig::level_sstable_max_count[1] / NoFDBConfig::reserve_space_multiplier[1])));
    bg_work_finished_signal_.Wait();
  }
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 end %lu %lu\n", this->ss_manager_->GetSSTableAllocator()->GetSpaceAvailableInFiles(1), (size_t)(NoFDBConfig::level_sstable_max_count[1] - (size_t)(NoFDBConfig::level_sstable_max_count[1] / NoFDBConfig::reserve_space_multiplier[1])));
  env_->Schedule(&NoFDBImpl::BGCompactionL0Work, this, rocksdb::Env::HIGH);
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 end to schedule\n");
}

void NoFDBImpl::BGCompactionL0Work(void* db) {
  reinterpret_cast<NoFDBImpl*>(db)->BackgroundCompactionL0Call();
  NOFDB_LOG_INFO("MaybeScheduleCompactionL0 schedule end\n");
}

Status NoFDBImpl::RemoveObsoleteZonesLN() {
  NOFDB_LOG_INFO("RemoveObsoleteZonesLN wati for mutex_\n");
  mutex_.AssertHeld();
  Status s = versions_->ReclaimStaleSSTablesLN(&mutex_, &bg_work_finished_signal_, _lock_imm_and_version_ref);
  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: Reclaiming LN zones\n");
  }
  return s;
}

// TRACE: Compaction LN
void NoFDBImpl::BackgroundCompaction(int number) {
  NOFDB_LOG_INFO("BackgroundCompaction wati for mutex_\n");
  mutex_.AssertHeld();

  Status s;
  NoFDBVersion* current = versions_->current();
  uint64_t before = 0;

  // Not a valid compaction
  if (current->CompactionLevel() >= NoFDBConfig::level_count) {
    NOFDB_LOG_ERROR("ERROR: LN Compaction: not a valid compaction level \n");
    return;
  }

  // It is possible that we only need deletes (and not compaction)
  // This happens when a lot of readers or threads kept references to the MVCC (hence we could not delete)
  if (versions_->OnlyNeedDeletes(current->CompactionLevel())) {
    // TODO: we should probably wait a while instead of spamming reset requests.
    // Then probably all clients are done with their reads on old versions.
    before = NOFDB_DIAG_TIME_START(clock_);
    s = RemoveObsoleteZonesLN();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_reset_LN_counter_, clock_, before);
    versions_->RecalculateScore();
    if (!s.ok()) {
      bg_error_ = s;
      NOFDB_LOG_ERROR("ERROR: LN compaction: Can not reclaim LN zones\n");
    }
    NOFDB_LOG_DEBUG("BG Operation: LN only reclaimed\n");
    return;
  }

  bool istrivial = false;
  uint64_t level_out;

  // Compact LN to storage and prepare version
  NoFDBVersionEdit edit;
  {
    // Pick compaction
    before = NOFDB_DIAG_TIME_START(clock_);
    level_out = current->CompactionLevel();
    NoFDBCompaction* c = versions_->PickCompaction(level_out, reserved_comp_, number + 1);
    while(/*(reserve_claimed_ != number + 1 && reserve_claimed_ != -1) || */c->HasOverlapWithOtherCompaction(reserved_comp_, number + 1) || c->IsBusy()) {
      NOFDB_LOG_DEBUG(
          "BG Operation: LN compaction: Overlap with L0 write %u %u %u\n",
          (reserve_claimed_ != number + 1 && reserve_claimed_ != -1),
          c->HasOverlapWithOtherCompaction(reserved_comp_, number + 1), c->IsBusy());
      delete c;
      reserve_claimed_ = reserve_claimed_ == -1 ? number + 1 : reserve_claimed_;
      uint64_t before_wait = NOFDB_DIAG_TIME_START(clock_);
      bg_compaction_signal_.Wait();
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_wait_compaction_LN_, clock_, before_wait);
      current = versions_->current();
      level_out = current->CompactionLevel();
      c = versions_->PickCompaction(level_out, reserved_comp_, number + 1);
    }
    reserve_claimed_ = reserve_claimed_ == number + 1 ? -1 : reserve_claimed_;
    c->GetCompactionTargets(&reserved_comp_[number + 1]);
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_pick_compaction_LN_, clock_, before);

    NOFDB_LOG_INFO("BackgroundCompaction compaction start\n");
    // Do compaction
    before = NOFDB_DIAG_TIME_START(clock_);
    //_lock_imm_and_version_ref->lock();
    current->Ref();
    //_lock_imm_and_version_ref->unlock();
    istrivial = c->IsTrivialMove();
    mutex_.Unlock();
    c->MarkCompactedTablesAsDead(&edit);
    if (istrivial) {
      NOFDB_LOG_INFO("BG Operation: Starting LN Trivial move\n");
      s = c->DoTrivialMove(&edit);
      NOFDB_LOG_INFO("BG Operation: Finished LN Trivial move\n");
    }else{
      NOFDB_LOG_INFO("BG Operation: Starting LN Non-trivial compaction\n");
      // TRACE: Compaction LN
      s = c->DoCompaction(&edit);
      // Compaction perf counters
      NOFDB_DIAG_ONLY({
        compaction_setup_perf_counter_ += c->GetCompactionSetupPerfCounter();
        compaction_k_merge_perf_counter_ += c->GetCompactionKMergePerfCounter();
        compaction_flush_perf_counter_ += c->GetCompactionFlushPerfCounter();
        compaction_breakdown_perf_counter_ +=
            c->GetCompactionBreakdownPerfCounter();
      });
      NOFDB_LOG_INFO("BG Operation: Finished LN Non-trivial compaction\n");
    }
    NOFDB_LOG_INFO("BackgroundCompaction compaction end\n");
    // Note if this delete is not reached, a stale version will remain in memory
    // for the rest of this session (memory leak).
    delete c;
    NOFDB_LOG_INFO("BackgroundCompaction wati for mutex_\n");
    mutex_.Lock();
    if (istrivial) {
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_trivial_LN_, clock_, before);
    } else {
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_LN_, clock_, before);
    }
    //_lock_imm_and_version_ref->lock();
    current->Unref();
    //_lock_imm_and_version_ref->unlock();

    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction LN: Could not compact\n");
      bg_error_ = s;
      return;
    }
  }

  // Apply version
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    s = versions_->LogAndApply(&edit, _lock_imm_and_version_ref);
    reserved_comp_[number + 1].clear();
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_version_edit_LN_, clock_, before);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction LN: Could not apply to version\n");
      bg_error_ = s;
      return;
    }
    // Diag
    compactions_[current->CompactionLevel()]++;
  }

  NOFDB_LOG_INFO("RemoveObsoleteZonesLN begin\n");
  // Reset LN zones
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    s = s.ok() ? RemoveObsoleteZonesLN() : s;
    if(istrivial){
      NOFDB_LOG_INFO("Simple move block from %lu to %lu\n", level_out, level_out + 1);
      this->ss_manager_->GetSSTableAllocator()->MoveBlankBlock(level_out, level_out + 1);
    }
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_reset_LN_counter_, clock_, before);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction LN: Resetting LN zones\n");
      bg_error_ = s;
    }
    NOFDB_LOG_INFO("RemoveObsoleteZonesLN end\n");
    // LN compaction uses bytes (dead and alive) to determine score
    versions_->RecalculateScore();
  }
  NOFDB_LOG_INFO("BackgroundCompaction end\n");

  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: Compaction LN: error in flow control of %s:%s \n",
                    __FILE__, __func__);
    bg_error_ = s;
  }
}

void NoFDBImpl::BackgroundCompactionCall(int number) {
  NOFDB_LOG_INFO("BackgroundCompactionCall wati for mutex_\n");
  MutexLock l(&mutex_);
  assert(bg_compaction_scheduled_[number]);
  // TODO: How to deal with background errors?
  if (!bg_error_.ok()) {
  } else {
    NOFDB_LOG_INFO("BG operation: LN compaction started\n");
    uint64_t before = NOFDB_DIAG_TIME_START(clock_);
    BackgroundCompaction(number);
    NOFDB_DIAG_ADD_TIMING_SINCE(compaction_compaction_LN_total_, clock_, before);
    NOFDB_LOG_INFO("BG operation: LN compaction finished\n");
  }
  this->SetLNCompactionNumberFalse(number);
  forced_schedule_ = false;
  // Background operations can cascade, but shutdown if ordered
  if (!shutdown_) {
    MaybeScheduleCompaction(false);
  }
  // TODO: investigate if all signals are needed
  bg_work_finished_signal_.SignalAll();
  bg_compaction_signal_.SignalAll();
  //bg_flush_work_finished_signal_.SignalAll();
  //bg_work_l0_finished_signal_.SignalAll();
}

// TRACE: Compaction LN
void NoFDBImpl::BGCompactionWork(void* compaction_data) {
  CompactionData* compaction_data_temp = (CompactionData*)compaction_data;
  reinterpret_cast<NoFDBImpl*>(compaction_data_temp->_db)->BackgroundCompactionCall(compaction_data_temp->_number);
  delete compaction_data_temp;
  NOFDB_LOG_INFO("MaybeScheduleCompaction schedule end\n");
}

// TRACE: Compaction LN
void NoFDBImpl::MaybeScheduleCompaction(bool force) {
  NOFDB_LOG_INFO("MaybeScheduleCompaction start\n");
  NOFDB_LOG_INFO("MaybeScheduleCompaction wati for mutex_\n");
  mutex_.AssertHeld();
  // No duplicate or unnecessary compactions
  if (!bg_error_.ok()) {
    NOFDB_LOG_INFO("MaybeScheduleCompaction error\n");
    return;
  } else if (GetLNCompactionNumber() == -1) {
    NOFDB_LOG_INFO("MaybeScheduleCompaction continue\n");
    return;
  } else if (!force && !versions_->NeedsCompaction()) {
    NOFDB_LOG_INFO("MaybeScheduleCompaction end\n");
    return;
  }
  forced_schedule_ = force;
  int number = this->GetLNCompactionNumber();
  this->SetLNCompactionNumberTrue(number);
  CompactionData* compaction_data = new CompactionData(this, number);
  env_->Schedule(&NoFDBImpl::BGCompactionWork, compaction_data, rocksdb::Env::LOW);
  NOFDB_LOG_INFO("MaybeScheduleCompaction end to schedule\n");
}

}  // namespace ROCKSDB_NAMESPACE
