#ifndef TABLE_CACHE_ITERATOR_H_
#define TABLE_CACHE_ITERATOR_H_

#include "db/nofdb/table/nofdb_table_cache.h"
#include "db/dbformat.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class TableCacheIterator : public Iterator {
public:
  TableCacheIterator(LockedIterator* lit, Iterator* iter, NoFDBTableCache* table_cache, Cache::Handle* handle);
  ~TableCacheIterator() override;

  bool Valid() const override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Seek(const Slice& target) override;
  void Next() override;
  void Prev() override;
  Slice key() const override;
  Slice value() const override;
  Status status() const override;
  void SeekForPrev(const Slice& target) override;
  rocksdb::Status Refresh() override;

private:
  Iterator* _iter;
  LockedIterator* _lit;
  NoFDBTableCache* _table_cache;
  Cache::Handle* handle_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // TABLE_CACHE_ITERATOR_H_