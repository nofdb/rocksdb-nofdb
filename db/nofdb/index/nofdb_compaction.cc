#include "db/nofdb/index/nofdb_compaction.h"

#include <numeric>

#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/table/iterators/merging_iterator.h"
#include "db/nofdb/table/iterators/sstable_ln_iterator.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

NoFDBCompaction::NoFDBCompaction(NoFDBVersionSet* vset, uint8_t first_level,
                                 Env* env)
    : first_level_(first_level),
      max_lba_count_((NoFDBConfig::max_bytes_sstable_ln + vset->lba_size_ - 1) /
                     vset->lba_size_),
      vset_(vset),
      version_(nullptr),
      busy_(false),
      clock_(SystemClock::Default().get()),
      env_(env) 
{
  // Initialise array to 0s
  for (size_t i = 0; i < NoFDBConfig::level_count; i++) {
    level_ptrs_[i] = 0;
  }
}

NoFDBCompaction::~NoFDBCompaction() 
{
  if (version_ != nullptr) {
    version_->Unref();
  }
}

bool NoFDBCompaction::HasOverlapWithOtherCompaction(std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num>& compaction_metas, int number){
  for(uint64_t i = 0; i < 1 + NoFDBConfig::backgroud_thread_num; i++){
    if(i == number){
      continue;
    }
    std::vector<SSMetaData*> metas = compaction_metas[i];
    for (const auto& target : metas) {
      for (const auto& c0 : targets_[0]) {
        if (target->version_no == c0->version_no) {
          return true;
        }
      }
      for (const auto& c1 : targets_[1]) {
        if (target->version_no == c1->version_no) {
          return true;
        }
      }
    }
  }
  if(number == 0){
    return false;
  }else{
    std::vector<SSMetaData*> now_metas = compaction_metas[number];
    if(now_metas.size() == 0){
      return false;
    }
    InternalKey now_smallest, now_largest;
    this->version_->vset_->GetRange(now_metas, &now_smallest, &now_largest);
    for(uint64_t i = 1; i < 1 + NoFDBConfig::backgroud_thread_num; i++){
      if(i == number){
        continue;
      }
      std::vector<SSMetaData*> metas = compaction_metas[i];
      if(metas.size() == 0){
        continue;
      }
      InternalKey smallest, largest;
      this->version_->vset_->GetRange(metas, &smallest, &largest);
      const Comparator* user_cmp = this->version_->vset_->icmp_.user_comparator();
      if (user_cmp->Compare(now_smallest.user_key(), largest.user_key()) == 0 ||
          user_cmp->Compare(smallest.user_key(), now_largest.user_key()) == 0) {
        return true;
      }
    }
  }
  return false;
}

void NoFDBCompaction::GetCompactionTargets(
    std::vector<SSMetaData*>* metas) 
{
  metas->clear();
  metas->insert(metas->end(), targets_[0].begin(), targets_[0].end());
  metas->insert(metas->end(), targets_[1].begin(), targets_[1].end());
}

static uint64_t LbasInSSTables(const std::vector<SSMetaData*>& ss) 
{
  return std::accumulate(ss.begin(), ss.end(), 0,
                         [](int64_t sum, SSMetaData* sstable) {
                           return sum + sstable->LBAInfo.lba_count_;
                         });
}

static uint64_t MaxGrandParentOverlapBytes(uint64_t lba_size) 
{
  return NoFDBConfig::compaction_max_grandparents_overlapping_tables *
         (((NoFDBConfig::max_bytes_sstable_ln + lba_size - 1) / lba_size) *
          lba_size);
}

bool NoFDBCompaction::IsTrivialMove() const 
{
  NOFDB_LOG_INFO("IsTrivialMove targets_[0].size() %lu, targets_[1].size() %lu, LbasInSSTables(grandparents_) %lu\n", targets_[0].size(), targets_[1].size(), LbasInSSTables(grandparents_));
  // A move is trivial if it requires no merging in the next level.
  // Unlesss, a move has many impacts on grandparents (level + 2), requiring
  // high costs later.
  return targets_[0].size() == 1 && targets_[1].size() == 0 &&
         LbasInSSTables(grandparents_) <=
             MaxGrandParentOverlapBytes(vset_->lba_size_);
}

// TRACE: Compaction L0 Copy SSTable
Status NoFDBCompaction::DoTrivialMove(NoFDBVersionEdit* edit) 
{
  Status s = Status::OK();
  SSMetaData* old_meta = targets_[0][0];
  SSMetaData meta;
  s = vset_->sstable_manager_->CopySSTable(first_level_, first_level_ + 1, *old_meta, &meta);
  meta.version_no = vset_->NewSSNumber();
  if (!s.ok()) {
    return s;
  }
  edit->AddSSDefinition(first_level_ + 1, meta);
  return s;
}

void NoFDBCompaction::MarkCompactedTablesAsDead(NoFDBVersionEdit* edit) 
{
  for (int i = 0; i <= 1; i++) {
    std::vector<SSMetaData*>::const_iterator base_iter =
        targets_[i].begin();
    std::vector<SSMetaData*>::const_iterator base_end = targets_[i].end();
    if (base_iter == base_end) {
      continue;
    }
    uint64_t lba = (*base_iter)->LBAInfo.lba_start_;
    uint64_t number = (*base_iter)->version_no;
    uint64_t count = 0;
    for (; base_iter != base_end; ++base_iter) {
      if (i == 0 && first_level_ > 0 && IsTrivialMove()) {
        edit->RemoveSSDefinitionOnlyMeta(i + first_level_, *(*base_iter));
      } else {
        edit->RemoveSSDefinition(i + first_level_, *(*base_iter));
      }
      if ((*base_iter)->version_no < number) {
        number = (*base_iter)->version_no;
        lba = (*base_iter)->LBAInfo.lba_start_;
      }
      count += (*base_iter)->LBAInfo.lba_offset_;
    }

    // Setup deleted range when on L0
    // TODO: we no longer use this. remove
    if (i + first_level_ == 0) {
      // Carry over (move head of deleted range)
      std::pair<uint64_t, uint64_t> new_deleted_range;
      if (vset_->current_->ss_deleted_range_.first != 0) {
        new_deleted_range =
            std::make_pair(vset_->current_->ss_deleted_range_.first,
                           count + vset_->current_->ss_deleted_range_.second);
      } else {
        // No deleted range yet, so create one.
        new_deleted_range = std::make_pair(lba, count);
      }
      edit->AddDeletedRange(new_deleted_range);
    }
  }
}

// 这里返回的是 SSTableIterator
Iterator* NoFDBCompaction::GetLNIterator(void* arg, const Slice& file_value,
                                         const Comparator* cmp) 
{
  NoFDBSSTableManager* sst_mgr = reinterpret_cast<NoFDBSSTableManager*>(arg);
  Iterator* iterator = sst_mgr->GetLNIterator(file_value, cmp);
  return iterator;
}

Iterator* NoFDBCompaction::MakeCompactionIterator(){
  NOFDB_LOG_INFO("MakeCompactionIterator start\n");
  size_t iterators_needed = 0;
  iterators_needed += first_level_ == 0 ? targets_[0].size() : 1;
  iterators_needed += 1;
  Iterator** iterators = new Iterator*[iterators_needed];
  size_t iterator_index = 0;

  if (first_level_ == 0){
    // NOFDB_LOG_INFO("MakeCompactionIterator L0 start\n");
    // const std::vector<SSMetaData*>& l0ss = targets_[0];
    // std::vector<SSMetaData*>::const_iterator base_iter = l0ss.begin();
    // std::vector<SSMetaData*>::const_iterator base_end = l0ss.end();
    // for (; base_iter != base_end; ++base_iter) {
    //   iterators[iterator_index++] = vset_->sstable_manager_->NewIterator(
    //       0, **base_iter, vset_->icmp_.user_comparator());
    // }
    // NOFDB_LOG_INFO("MakeCompactionIterator L0 end\n");
    std::vector<Iterator*> get_iterators;
    NOFDB_LOG_INFO("MakeCompactionIterator L0 start\n");
    const std::vector<SSMetaData*>& level0_metas = targets_[0];
    Status status = vset_->sstable_manager_->MergeGetNewIterator(0, vset_->icmp_.user_comparator(), level0_metas, get_iterators);
    uint64_t counts = get_iterators.size();
    for(uint64_t i = 0; i < counts; i++){
      iterators[iterator_index++] = get_iterators[i];
    }
    NOFDB_LOG_INFO("MakeCompactionIterator L0 end\n");
  }
  NOFDB_LOG_INFO("MakeCompactionIterator LN satrt\n");
  for (int i = first_level_ == 0 ? 1 : 0; i <= 1; i++){
    iterators[iterator_index++] = new LNIterator(new LNIndexIterator(vset_->icmp_.user_comparator(), &targets_[i], first_level_ + i),
                                                  &GetLNIterator, vset_->sstable_manager_, vset_->icmp_.user_comparator(), env_);
  }
  NOFDB_LOG_INFO("MakeCompactionIterator LN end\n");
  NOFDB_LOG_INFO("MakeCompactionIterator end\n");
  return NewMergingIterator(&vset_->icmp_, iterators, iterators_needed);
}

/**
// MODIFIED: 将 Compaction 阶段的 L0 与 LN Iterator 统一为 SSTableIterator，
// 可能会产生性能劣化
Iterator* NoFDBCompaction::MakeCompactionIterator() 
{
  size_t iterators_needed = 0;
  // need an iterator for each target sstable, no matter L0 or LN
  // may encounter performance degredation
  iterators_needed += targets_[0].size() + targets_[1].size();
  // Variables to hold the iterators
  Iterator** iterators = new Iterator*[iterators_needed];
  size_t iterator_index = 0;

  // Add L0 iterators
  const std::vector<SSMetaData*>& l0ss = targets_[0];
  std::vector<SSMetaData*>::const_iterator l0_iter = l0ss.begin();
  std::vector<SSMetaData*>::const_iterator l0_end = l0ss.end();
  for (; l0_iter != l0_end; ++l0_iter) 
  {
    iterators[iterator_index++] = vset_->sstable_manager_->NewIterator(
        0, **l0_iter, vset_->icmp_.user_comparator());
  }
  // Add LN iterators
  const std::vector<SSMetaData*>& lnss = targets_[1];
  std::vector<SSMetaData*>::const_iterator ln_iter = lnss.begin();
  std::vector<SSMetaData*>::const_iterator ln_end = lnss.end();
  for (; ln_iter != ln_end; ++ln_iter)
  {
    iterators[iterator_index++] = vset_->sstable_manager_->NewIterator(
        (*ln_iter)->level, **ln_iter, vset_->icmp_.user_comparator());
  }

  assert(iterators_needed == iterator_index);

  // Merge all iterators together
  return NewMergingIterator(&vset_->icmp_, iterators, iterators_needed);
}
*/

void NoFDBCompaction::DeferCompactionWrite(void* deferred_compaction) 
{
  DeferredLNCompaction* deferred =
      reinterpret_cast<DeferredLNCompaction*>(deferred_compaction);
  while (true) {
    // Wait for task
    deferred->mutex_.Lock();
    if (deferred->index_ >= deferred->deferred_builds_.size()) {
      // Host asked the defer thread to die, so die.
      if (deferred->last_) {
        break;
      }
      deferred->new_task_.Wait();
    }

    // Set current task
    NoFDBSSTableBuilder* current_builder =
        deferred->deferred_builds_[deferred->index_];
    deferred->mutex_.Unlock();

    // Process task
    Status s = Status::OK();
    if (current_builder == nullptr) {
      NOFDB_LOG_ERROR("ERROR: Deferred compaction: current builder == nullptr");
      s = Status::Corruption();
    } else {
      s = current_builder->Flush();
    }
    // TODO: error must be stored in deferred data to propogate the issue.

    // Add to (potential) version structure
    deferred->mutex_.Lock();
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Deferred compaction: error writing table\n");
    } else {
      deferred->edit_->AddSSDefinition(deferred->level_,
                                       *(current_builder->GetMeta()));
      delete current_builder;
      deferred->deferred_builds_[deferred->index_] = nullptr;
    }

    // Finish task
    deferred->index_++;
    deferred->new_task_.SignalAll();
    deferred->mutex_.Unlock();
  }
  // Die
  deferred->done_ = true;
  deferred->new_task_.SignalAll();
  deferred->mutex_.Unlock();
}

// TRACE: Compaction Write SSTable
Status NoFDBCompaction::FlushSSTable(NoFDBSSTableBuilder** builder,
                                     NoFDBVersionEdit* edit,
                                     SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit)
{
  Status status = Status::OK();
  // Setup flush task
  NoFDBSSTableBuilder* current_builder = *builder;
  meta->version_no = vset_->NewSSNumber();
  status = current_builder->Finalise();
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Compaction: Error creating flush task\n");
  }

  // Either defer or block current thread and do it now
  if (NoFDBConfig::compaction_allow_deferring_writes) {
    // It is possible the deferred threads mailbox is full, be polite and wait.
    deferred_.mutex_.Lock();
    while (deferred_.deferred_builds_.size() > deferred_.index_ &&
           deferred_.deferred_builds_.size() - deferred_.index_ >
               NoFDBConfig::compaction_maximum_deferred_writes) {
      deferred_.new_task_.Wait();
    }

    // Push task to deferred thread
    deferred_.deferred_builds_.push_back(current_builder);
    deferred_.new_task_.SignalAll();
    deferred_.mutex_.Unlock();
    metas_.push_back(new SSMetaData);

    // Create a new task to do in the main thread
    current_builder = vset_->sstable_manager_->NewNoFDBSSTableBuilder(
        first_level_ + 1, metas_[metas_.size() - 1]);
    *builder = current_builder;
    return status;
  } else {
    // Flush manually
    // TRACE: Flush Compaction
    if(NoFDBConfig::insert_cache_while_create_new_sstable){
      SSTableIndexCompressed** iterator = new SSTableIndexCompressed*[1];
      *iterator = nullptr;
      status = current_builder->Flush(true, batch_ios, is_submit, &(this->vset_->icmp_), iterator);
      if (!status.ok() || *iterator == nullptr || !(*iterator)->ok()) {
        NOFDB_LOG_ERROR("ERROR: Compaction: invalid SSTable cache iterator\n");
        if (status.ok()) {
          status = Status::Corruption("invalid SSTable cache iterator");
        }
      } else if(NoFDBConfig::use_index_cache){
        this->vset_->_index_cache->InsertCache(*meta, *iterator);
      }
      if(status.ok() && NoFDBConfig::use_global_index_cache){
        this->vset_->_global_index_cache->InsertCache(*iterator);
      }else if(status.ok() && NoFDBConfig::use_flatmap_cache){
        this->vset_->_flatmap_cache->InsertCache(*iterator);
      }
    }else{
      status = current_builder->Flush(true, batch_ios, is_submit);
    }
    if (status.ok()) {
      edit->AddSSDefinition(first_level_ + 1, *meta);
    } else {
      NOFDB_LOG_ERROR("ERROR: Compaction: Error writing table\n");
    }

    // Cleanup our work and create a new task.
    delete current_builder;
    current_builder =
        vset_->sstable_manager_->NewNoFDBSSTableBuilder(first_level_ + 1, meta);
    *builder = current_builder;
    return status;
  }
}

bool NoFDBCompaction::IsBaseLevelForKey(const Slice& user_key) 
{
  // Look if the key has potential to live further in the tree.
  const Comparator* user_cmp = vset_->icmp_.user_comparator();
  for (size_t lvl = first_level_ + 1; lvl < NoFDBConfig::level_count; lvl++) {
    const std::vector<SSMetaData*>& sstables = vset_->current_->ss_[lvl];
    while (level_ptrs_[lvl] < sstables.size()) {
      SSMetaData* m = sstables[level_ptrs_[lvl]];
      if (user_cmp->Compare(user_key, m->largest.user_key()) <= 0) {
        // We've advanced far enough
        if (user_cmp->Compare(user_key, m->smallest.user_key()) >= 0) {
          // Key falls in this file's range, so definitely not base level
          return false;
        }
        break;
      }
      level_ptrs_[lvl]++;
    }
  }
  return true;
}

// TRACE: Compaction L0, LN
Status NoFDBCompaction::DoCompaction(NoFDBVersionEdit* edit) 
{
  Status s = Status::OK();
  SSMetaData meta;
  NoFDBSSTableBuilder* builder;

  uint64_t before = NOFDB_DIAG_TIME_START(clock_);
  // Spawn deferred thread (if we have enabled it)
  if (NoFDBConfig::compaction_allow_deferring_writes) {
    deferred_.edit_ = edit;
    deferred_.level_ = first_level_ + 1;
    env_->Schedule(&NoFDBCompaction::DeferCompactionWrite, &(this->deferred_),
                   rocksdb::Env::LOW);
    // Setup our joblist
    metas_.push_back(new SSMetaData);
    builder = vset_->sstable_manager_->NewNoFDBSSTableBuilder(
        first_level_ + 1, metas_[metas_.size() - 1]);
  } else {
    // Setup our job(list). We can only process one at the same time without
    // deferred.
    NOFDB_LOG_INFO("DoCompaction get builder start from level %lu to level %lu\n", first_level_, first_level_ + 1);
    builder =
        vset_->sstable_manager_->NewNoFDBSSTableBuilder(first_level_ + 1, &meta);
    NOFDB_LOG_INFO("DoCompaction get builder end\n");
  }

  NOFDB_LOG_INFO("DoCompaction setup sstable iterator start\n");
  // Setup SSTable iterator
  Iterator* merger;
  {
    merger = MakeCompactionIterator();
    merger->SeekToFirst();
    if (!merger->Valid()) {
      delete merger;
      NOFDB_LOG_ERROR("ERROR: Compaction: Merging iterator invalid\n");
      return Status::Corruption("No valid merging iterator");
    }
  }
  NOFDB_DIAG_ADD_TIMING_SINCE(compaction_setup_perf_counter_, clock_, before);
  NOFDB_LOG_INFO("DoCompaction setup sstable iterator end\n");

  // Iterate over SSTable iterator, merge and write
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  SequenceNumber min_seq = vset_->LastSequence();
  const Comparator* ucmp = vset_->icmp_.user_comparator();
  std::vector<NoFIORequest*> batch_ios;
  uint64_t sstable_num = 0;
  {
    // K-way Merge-sort old SSTables and write new SSTables
    before = NOFDB_DIAG_TIME_START(clock_);
    NOFDB_LOG_INFO("DoCompaction merge start\n");
    for (; merger->Valid(); merger->Next()) {
      const Slice& key = merger->key();
      const Slice& value = merger->value();
      bool drop = false;

      // verify if key is valid or should be dropped
      if (!ParseInternalKey(key, &ikey, false).ok()) {
        // Do not hide error keys
        current_user_key.clear();
        has_current_user_key = false;
        last_sequence_for_key = kMaxSequenceNumber;
        NOFDB_LOG_ERROR("ERROR: Compaction: Invalid key found\n");
        s = Status::Corruption("invalid internal key during NoFDB compaction");
        break;
      } else {
        if (!has_current_user_key ||
            ucmp->Compare(ikey.user_key, Slice(current_user_key)) != 0) {
          // first occurrence of this user key
          current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
          has_current_user_key = true;
          last_sequence_for_key = kMaxSequenceNumber;
        }
        // Check if key is "shadowed" and can be dropped
        if (last_sequence_for_key <= min_seq) {
          drop = true;
        } else if (ikey.type == kTypeDeletion && ikey.sequence <= min_seq &&
                   IsBaseLevelForKey(ikey.user_key)) {
          drop = true;
        }
      }
      // Ensure that next iteration we can recognise the key
      last_sequence_for_key = ikey.sequence;

      // Add key to "new" tables or drop key
      if (drop) {
      } else {
        // Estimate impact on size and determine if we need to flush first
        uint64_t max_size = max_lba_count_;
        if ((builder->GetSize() + builder->EstimateSizeImpact(key, value) +
             vset_->lba_size_ - 1) /
                vset_->lba_size_ >=
            max_size) {
          sstable_num++;
          NOFDB_DIAG_ADD_TIMING_SINCE(compaction_k_merge_perf_counter_, clock_, before);
          before = NOFDB_DIAG_TIME_START(clock_);
          if (NoFDBConfig::compaction_allow_deferring_writes) {
            if(sstable_num % NoFDBConfig::batch_processing_multiplier == 0){
              s = FlushSSTable(&builder, edit, metas_[metas_.size() - 1], &batch_ios, true);
              for (auto& batch_io: batch_ios) {
                if (batch_io != nullptr) {
                    spdk_dma_free(batch_io->buffer);
                    delete batch_io;
                    batch_io = nullptr;
                }
              }
              batch_ios.clear();
            }else{
              s = FlushSSTable(&builder, edit, metas_[metas_.size() - 1], &batch_ios, false);
            }
          } else {
            if(sstable_num % NoFDBConfig::batch_processing_multiplier == 0){
              s = FlushSSTable(&builder, edit, &meta, &batch_ios, true);
              for (auto& batch_io: batch_ios) {
                if (batch_io != nullptr) {
                    spdk_dma_free(batch_io->buffer);
                    delete batch_io;
                    batch_io = nullptr;
                }
              }
              batch_ios.clear();
            }else{
              s = FlushSSTable(&builder, edit, &meta, &batch_ios, false);
            }
          }
          if (!s.ok()) {
            NOFDB_LOG_ERROR("ERROR: Compaction: Could not flush\n");
            break;
          }
          NOFDB_DIAG_ADD_TIMING_SINCE(compaction_flush_perf_counter_, clock_, before);
          before = NOFDB_DIAG_TIME_START(clock_);
        }
        // Only now add key to SSTable
        s = builder->Apply(key, value);
      }
    }
    NOFDB_LOG_INFO("DoCompaction merge end\n");

    NOFDB_LOG_INFO("DoCompaction flush start\n");
    // Now write the last remaining SSTable to storage
    if (s.ok() && builder->GetSize() > 0) {
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_k_merge_perf_counter_, clock_, before);
      before = NOFDB_DIAG_TIME_START(clock_);
      if (NoFDBConfig::compaction_allow_deferring_writes) {
        // TRACE: Compaction Write SSTable
        s = FlushSSTable(&builder, edit, metas_[metas_.size() - 1], &batch_ios, true);
        for (auto& batch_io: batch_ios) {
          if (batch_io != nullptr) {
              spdk_dma_free(batch_io->buffer);
              delete batch_io;
              batch_io = nullptr;
          }
        }
        batch_ios.clear();
      } else {
        s = FlushSSTable(&builder, edit, &meta, &batch_ios, true);
        for (auto& batch_io: batch_ios) {
          if (batch_io != nullptr) {
              spdk_dma_free(batch_io->buffer);
              delete batch_io;
              batch_io = nullptr;
          }
        }
        batch_ios.clear();
      }
      if (!s.ok()) {
        NOFDB_LOG_ERROR("ERROR: Compaction: Could not flush last SSTable\n");
      }
      NOFDB_DIAG_ADD_TIMING_SINCE(compaction_flush_perf_counter_, clock_, before);
    }
    NOFDB_LOG_INFO("DoCompaction flush end\n");
  }
  // uint64_t batch_ios_size = batch_ios.size();
  // for(uint64_t i = 0; i < batch_ios_size; i++){
  //   spdk_dma_free(batch_ios[i]->buffer);
  //   delete batch_ios[i];
  // }

  // Shutdown deffered thread
  before = NOFDB_DIAG_TIME_START(clock_);
  {
    if (NoFDBConfig::compaction_allow_deferring_writes) {
      deferred_.mutex_.Lock();
      deferred_.last_ = true;
      deferred_.new_task_.SignalAll();
      while (!deferred_.done_) {
        deferred_.new_task_.Wait();
        deferred_.mutex_.Unlock();
      }
      NOFDB_LOG_DEBUG("Deferred compaction quiting \n");
      for (int i = metas_.size() - 1; i >= 0; i--) {
        delete metas_[i];
      }
      deferred_.index_ = 0;
      deferred_.last_ = false;
      deferred_.done_ = false;
    }
  }

  // Cleanup
  delete merger;
  NOFDB_DIAG_ADD_TIMING_SINCE(compaction_breakdown_perf_counter_, clock_, before);
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
