#ifndef NOFDB_SSTABLE_LN_ITERATOR_H
#define NOFDB_SSTABLE_LN_ITERATOR_H

#include "db/dbformat.h"
#include "db/nofdb/table/iterators/iterator_wrapper.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

/**
 * LNIterator 包含两层迭代器：
 * 第一层 outer_iter_ (LNIndexIterator) 用于在 inner_iter_ (SSTableIterator) 之间切换迭代；
 * 第二层 inner_iter_ (SSTableIterator) 用于在 SSTable 内部迭代 KV。
 */

namespace ROCKSDB_NAMESPACE {
/**
 * Iterates over individual SSTables in a Vector of Metadata.
 */
class LNIndexIterator : public Iterator {
 public:
  LNIndexIterator(const Comparator* cmp,
                 const std::vector<SSMetaData*>* slist,
                 const uint8_t level);
  static std::pair<SSMetaData, uint8_t> DecodeLNIterator(const Slice& file_value);
  ~LNIndexIterator();
  bool Valid() const override { return index_ < slist_->size(); }
  Slice key() const override {
    assert(Valid());
    return (*slist_)[index_]->largest.Encode();
  }
  Slice value() const override;
  Status status() const override { return Status::OK(); }
  void Seek(const Slice& target) override;
  void SeekForPrev(const Slice& target) override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Next() override;
  void Prev() override;

 private:
  const Comparator* cmp_;
  const uint8_t level_;
  const std::vector<SSMetaData*>* const slist_;
  // Iterator
  size_t index_;
  // This is mutable because value and key are const... As in LevelDB.
  mutable char value_buf_[256];
};

typedef Iterator* (*GetIteratorCallbackFunction)(void*, const Slice&,
                                             const Comparator*);

/** 
 * 根据对 metadata encoded 后的编码字符串，
 * 调用 callback 函数、得到 SSTableIterator 即 SSTable 内部迭代器
 */
struct SSTableIteratorPrefetcher {
  port::Mutex mut_;
  port::CondVar waiting_;
  bool done_{false};
  bool quit_{false};
  size_t tail_{0};
  size_t tail_read_{0};
  size_t index_{1};  // thats right, the first entry is not prefetched.
  std::vector<std::pair<std::string, Iterator*>> its;
  void* arg_;
  const Comparator* cmp_;
  GetIteratorCallbackFunction cb_func_;
  SSTableIteratorPrefetcher() : waiting_(&mut_) {}
};

class LNIterator : public Iterator {
 public:
  LNIterator(Iterator* ln_iterator, GetIteratorCallbackFunction zone_function,
             void* arg, const Comparator* cmp, Env* env = nullptr);
  ~LNIterator() override;
  bool Valid() const override { return inner_iter_.Valid(); }
  Slice key() const override {
    assert(Valid());
    return inner_iter_.key();
  }
  Slice value() const override {
    assert(Valid());
    return inner_iter_.value();
  }
  Status status() const override { return Status::OK(); }
  void Seek(const Slice& target) override;
  void SeekForPrev(const Slice& target) override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Next() override;
  void Prev() override;

 private:
  void SkipEmptyDataLbasForward();
  void SkipEmptyDataLbasBackward();
  void SetInnerIterator(Iterator* data_iter);
  void GetAndSetInnerIterator();

  GetIteratorCallbackFunction cb_function_;
  void* arg_;
  /**
   * LNIterator 包含两层迭代器：
   * 第一层 outer_iter_ (LNIndexIterator) 用于在 inner_iter_ (SSTableIterator) 之间切换迭代；
   * 第二层 inner_iter_ (SSTableIterator) 用于在 SSTable 内部迭代 KV。
   */
  IteratorWrapper outer_iter_;
  IteratorWrapper inner_iter_;
  std::string data_handle_;
  const Comparator* cmp_;
  Env* env_;
  bool prefetching_{false};
  /**
   * 预取后面多个 SSTableIterator 然后保存在内部 its 数组中。
   * 如果开启 prefetching，inner_iter_ 从 prefetcher.its 中获取后续 SSTable 内部迭代器
   */
  SSTableIteratorPrefetcher prefetcher_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_LN_ITERATOR_H