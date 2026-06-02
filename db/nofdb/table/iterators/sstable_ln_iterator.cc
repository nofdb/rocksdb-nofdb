#include "db/nofdb/table/iterators/sstable_ln_iterator.h"

#include "db/dbformat.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {
LNIndexIterator::LNIndexIterator(const Comparator* cmp,
                               const std::vector<SSMetaData*>* slist,
                               const uint8_t level)
    : cmp_(cmp), level_(level), slist_(slist), index_(slist->size()) {}

LNIndexIterator::~LNIndexIterator() = default;

// modified decoding offset
std::pair<SSMetaData, uint8_t> LNIndexIterator::DecodeLNIterator(const Slice& file_value) 
{
  SSMetaData meta;
  meta.LBAInfo.lba_start_ = DecodeFixed64(file_value.data());
  meta.LBAInfo.lba_end_ = DecodeFixed64(file_value.data() + 8);
  meta.LBAInfo.lba_count_ = DecodeFixed64(file_value.data() + 16);
  meta.LBAInfo.lba_offset_ = DecodeFixed64(file_value.data() + 24);
  // DecodeFixed8() is added in coding_lean.h
  meta.level = DecodeFixed8(file_value.data() + 32);
  meta.version_no = DecodeFixed64(file_value.data() + 33);

  return {meta, meta.level};
}

// modified encode offset
Slice LNIndexIterator::value() const 
{
  assert(Valid());
  // This memset is necessary to prevent leaking data into buf. Otherwise
  // validation checks can fail (corruption etc.).
  memset(value_buf_, 0, sizeof(value_buf_));
  
  // customize encode/decode for nofdb
  EncodeFixed64(value_buf_, (*slist_)[index_]->LBAInfo.lba_start_);
  EncodeFixed64(value_buf_ + 8, (*slist_)[index_]->LBAInfo.lba_end_);
  EncodeFixed64(value_buf_ + 16, (*slist_)[index_]->LBAInfo.lba_count_);
  EncodeFixed64(value_buf_ + 24, (*slist_)[index_]->LBAInfo.lba_offset_);
  EncodeFixed8(value_buf_ + 32, (*slist_)[index_]->level);
  EncodeFixed64(value_buf_ + 33, (*slist_)[index_]->version_no);
  
  // Note that there can be some padding of 0s at the end
  return Slice(value_buf_, sizeof(value_buf_));
}

void LNIndexIterator::Seek(const Slice& target) {
  index_ = NoFDBSSTableManager::FindSSTableIndex(cmp_, *slist_, target);
}

void LNIndexIterator::SeekForPrev(const Slice& target) {
  Seek(target);
  Prev();
}

void LNIndexIterator::SeekToFirst() { index_ = 0; }

void LNIndexIterator::SeekToLast() {
  index_ = slist_->empty() ? 0 : slist_->size() - 1;
}

void LNIndexIterator::Next() {
  assert(Valid());
  index_++;
}

void LNIndexIterator::Prev() {
  assert(Valid());
  index_ = index_ == 0 ? slist_->size() : index_ - 1;
}

static void LNIteratorPrefetcher(void* prefetch) {
  SSTableIteratorPrefetcher* iter_prefetcher = reinterpret_cast<SSTableIteratorPrefetcher*>(prefetch);
  while (true) 
  {
    iter_prefetcher->mut_.Lock();

    // Wait for tasks
    while (iter_prefetcher->index_ - iter_prefetcher->tail_read_ >
               NoFDBConfig::compaction_maximum_prefetches ||
           iter_prefetcher->index_ == iter_prefetcher->its.size()) 
    {
      if (iter_prefetcher->done_) {
        break;
      }
      iter_prefetcher->waiting_.Wait();
    }

    // Cleanup
    while (iter_prefetcher->tail_ + 1 < iter_prefetcher->tail_read_ &&
           iter_prefetcher->tail_ < iter_prefetcher->its.size()) 
    {
      // TODO: The iterator takes ownership of the data. Therefore, we can not
      // do manual deletion. This leads to anti-patterns and strange behaviour.
      // Investigate if there is chance of a memory-leak.
      iter_prefetcher->tail_++;
    }

    // No more work to do, so die
    if (iter_prefetcher->done_) 
    {
      iter_prefetcher->mut_.Unlock();
      break;
    }

    // Get more iterators
    {
      std::string handle = iter_prefetcher->its[iter_prefetcher->index_].first;
      iter_prefetcher->mut_.Unlock();
      Iterator* iter = (*(iter_prefetcher->cb_func_))(
          iter_prefetcher->arg_, Slice(handle), iter_prefetcher->cmp_);
      iter_prefetcher->mut_.Lock();
      iter_prefetcher->its[iter_prefetcher->index_].second = iter;
      iter_prefetcher->index_++;
    }

    // Allow the prefetch boss to continue
    iter_prefetcher->waiting_.SignalAll();
    iter_prefetcher->mut_.Unlock();
  }
  // Safely shutdown
  iter_prefetcher->mut_.Lock();
  iter_prefetcher->quit_ = true;
  iter_prefetcher->waiting_.SignalAll();
  iter_prefetcher->mut_.Unlock();
}

LNIterator::LNIterator(Iterator* ln_iterator,
                       GetIteratorCallbackFunction zone_function, void* arg,
                       const Comparator* cmp, Env* env)
    : cb_function_(zone_function),
      arg_(arg),
      outer_iter_(ln_iterator),
      inner_iter_(nullptr),
      cmp_(cmp),
      env_(env) 
{
  if (NoFDBConfig::compaction_allow_prefetching && env_ != nullptr) 
  {
    outer_iter_.SeekToFirst();
    while (outer_iter_.Valid()) 
    {
      Slice handle = outer_iter_.value();
      std::string assigned_;
      assigned_.assign(handle.data(), handle.size());
      prefetcher_.its.push_back(std::make_pair(assigned_, nullptr));
      outer_iter_.Next();
    }
    outer_iter_.SeekToFirst();
    // No prefetch when size is <= 1, in that case what is there to prefetch?
    if (prefetcher_.its.size() > 1) {
      prefetcher_.arg_ = arg_;
      prefetcher_.cmp_ = cmp_;
      prefetcher_.cb_func_ = cb_function_;
      env_->Schedule(&LNIteratorPrefetcher, &(this->prefetcher_),
                     rocksdb::Env::LOW);
      prefetching_ = true;
    }
  }
}

LNIterator::~LNIterator() {
  // TODO: This is an anti-pattern. We stall the destructor till prefetcher is
  // done
  if (prefetching_) {
    prefetcher_.mut_.Lock();
    prefetcher_.done_ = true;
    prefetcher_.waiting_.SignalAll();
    while (!prefetcher_.quit_) {
      prefetcher_.waiting_.Wait();
    }
    prefetcher_.mut_.Unlock();
  }
}

void LNIterator::Seek(const Slice& target) {
  outer_iter_.Seek(target);
  GetAndSetInnerIterator();
  if (inner_iter_.iter() != nullptr) inner_iter_.Seek(target);
  SkipEmptyDataLbasForward();
}

void LNIterator::SeekForPrev(const Slice& target) {
  Seek(target);
  Prev();
}

void LNIterator::SeekToFirst() {
  outer_iter_.SeekToFirst();
  GetAndSetInnerIterator();
  if (inner_iter_.iter() != nullptr) inner_iter_.SeekToFirst();
  SkipEmptyDataLbasForward();
}

void LNIterator::SeekToLast() {
  outer_iter_.SeekToLast();
  GetAndSetInnerIterator();
  if (inner_iter_.iter() != nullptr) inner_iter_.SeekToLast();
  SkipEmptyDataLbasForward();
}

void LNIterator::Next() {
  assert(Valid());
  inner_iter_.Next();
  SkipEmptyDataLbasForward();
}

void LNIterator::Prev() {
  assert(Valid());
  inner_iter_.Next();
  SkipEmptyDataLbasBackward();
}

// TODO
void LNIterator::SkipEmptyDataLbasForward() 
{
  while (inner_iter_.iter() == nullptr || !inner_iter_.Valid()) {
    if (!outer_iter_.Valid()) {
      SetInnerIterator(nullptr);
      return;
    }
    outer_iter_.Next();
    // prefetch hack
    if (outer_iter_.Valid() && prefetching_) 
    {
      prefetcher_.mut_.Lock();
      prefetcher_.tail_read_++;
      prefetcher_.waiting_.SignalAll();
      while (prefetcher_.tail_read_ >= prefetcher_.index_) {
        prefetcher_.waiting_.Wait();
      }
      Slice handle = prefetcher_.its[prefetcher_.tail_read_].first;
      if (handle.compare(outer_iter_.value()) != 0) {
        NOFDB_LOG_ERROR(
            "ERROR: LN iterator handle changed. This is "
            "unrecoverable.\n");
        exit(-1);
      }
      if (inner_iter_.iter() != nullptr &&
          handle.compare(data_handle_) == 0) {
        prefetcher_.mut_.Unlock();
      } else {
        SetInnerIterator(prefetcher_.its[prefetcher_.tail_read_].second);
        data_handle_.assign(handle.data(), handle.size());
        prefetcher_.mut_.Unlock();
      }
    } else {
      GetAndSetInnerIterator();
    }
    if (inner_iter_.iter() != nullptr) inner_iter_.SeekToFirst();
  }
}

void LNIterator::SkipEmptyDataLbasBackward() {
  while (inner_iter_.iter() == nullptr || !inner_iter_.Valid()) {
    if (!outer_iter_.Valid()) {
      SetInnerIterator(nullptr);
      return;
    }
    outer_iter_.Prev();
    GetAndSetInnerIterator();
    if (inner_iter_.iter() != nullptr) inner_iter_.SeekToFirst();
  }
}

void LNIterator::SetInnerIterator(Iterator* data_iter) {
  inner_iter_.Set(data_iter);
}

void LNIterator::GetAndSetInnerIterator() {
  if (!outer_iter_.Valid()) {
    SetInnerIterator(nullptr);
    return;
  }
  Slice handle = outer_iter_.value();
  if (inner_iter_.iter() != nullptr && handle.compare(data_handle_) == 0) {
    return;
  }
  Iterator* iter = (*cb_function_)(arg_, handle, cmp_);
  data_handle_.assign(handle.data(), handle.size());
  SetInnerIterator(iter);
}
}  // namespace ROCKSDB_NAMESPACE
