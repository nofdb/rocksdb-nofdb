#include "db/nofdb/table/iterators/table_cache_iterator.h"
#include "db/nofdb/table/iterators/iterator_wrapper.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"

namespace ROCKSDB_NAMESPACE {

TableCacheIterator::TableCacheIterator(
    LockedIterator* lit, Iterator* iter, 
    NoFDBTableCache* table_cache, Cache::Handle* handle
) : _lit(lit), _iter(iter), _table_cache(table_cache), handle_(handle) {}

TableCacheIterator::~TableCacheIterator() {
  if (handle_ != nullptr) {
    _table_cache->cache_->Release(handle_);
  }
}

bool TableCacheIterator::Valid() const {
  MutexLock lock(&_lit->mutex_);
  return _iter->Valid();
}

void TableCacheIterator::SeekToFirst() {
  MutexLock lock(&_lit->mutex_);
  _iter->SeekToFirst();
}

void TableCacheIterator::SeekToLast() {
  MutexLock lock(&_lit->mutex_);
  _iter->SeekToLast();
}

void TableCacheIterator::Seek(const Slice& target) {
  MutexLock lock(&_lit->mutex_);
  _iter->Seek(target);
}

void TableCacheIterator::Next() {
  MutexLock lock(&_lit->mutex_);
  _iter->Next();
}

void TableCacheIterator::Prev() {
  MutexLock lock(&_lit->mutex_);
  _iter->Prev();
}

Slice TableCacheIterator::key() const {
  MutexLock lock(&_lit->mutex_);
  return _iter->key();
}

Slice TableCacheIterator::value() const {
  MutexLock lock(&_lit->mutex_);
  return _iter->value();
}

Status TableCacheIterator::status() const {
  MutexLock lock(&_lit->mutex_);
  return _iter->status();
}

void TableCacheIterator::SeekForPrev(const Slice& target) {
  MutexLock lock(&_lit->mutex_);
  _iter->SeekForPrev(target);
}

rocksdb::Status TableCacheIterator::Refresh() {
  MutexLock lock(&_lit->mutex_);
  return _iter->Refresh();
}

}  // namespace ROCKSDB_NAMESPACE