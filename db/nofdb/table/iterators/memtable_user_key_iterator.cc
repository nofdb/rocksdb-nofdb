#include <algorithm>
#include "db/nofdb/table/iterators/memtable_user_key_iterator.h"
#include "memtable_user_key_iterator.h"

namespace ROCKSDB_NAMESPACE{

MemComparatorWrapper::MemComparatorWrapper(InternalIterator* iter, NoFDBMemtable* memtable, const Comparator* user_comparator)
    : _user_comparator(user_comparator), _iter(iter), _memtable(memtable){
}

MemComparatorWrapper::~MemComparatorWrapper(){
  this->_memtable->_mutex.Unlock();
  this->_memtable->Unref();
}

bool MemComparatorWrapper::Valid() const {
  return _iter->Valid();
}

void MemComparatorWrapper::SeekToFirst() {
  _iter->SeekToFirst();
}

void MemComparatorWrapper::SeekToLast() {
  _iter->SeekToLast();
}

void MemComparatorWrapper::Seek(const Slice& target) {
  Slice target_user_key = ExtractUserKey(target);

  ParsedInternalKey parsed_target;
  parsed_target.user_key = target_user_key;
  parsed_target.sequence = kMaxSequenceNumber;
  parsed_target.type = kTypeValue;
  
  std::string encoded_key;
  AppendInternalKey(&encoded_key, parsed_target);
  _iter->Seek(encoded_key);

  while (_iter->Valid()) {
    Slice current_user_key = ExtractUserKey(_iter->key());
    int cmp = _user_comparator->Compare(current_user_key, target_user_key);
    if (cmp >= 0) {
      break;
    }
    _iter->Next();
  }
}

void MemComparatorWrapper::Next() {
  _iter->Next();
}

void MemComparatorWrapper::Prev() {
  _iter->Prev();
}

Slice MemComparatorWrapper::key() const {
  return _iter->key();
}

Slice MemComparatorWrapper::value() const {
  return _iter->value();
}

Status MemComparatorWrapper::status() const {
  return _iter->status();
}

void MemComparatorWrapper::SeekForPrev(const Slice& target) {
  Slice target_user_key = ExtractUserKey(target);
  
  ParsedInternalKey parsed_target;
  parsed_target.user_key = target_user_key;
  parsed_target.sequence = 0;
  parsed_target.type = kTypeValue;
  
  std::string encoded_key;
  AppendInternalKey(&encoded_key, parsed_target);
  _iter->SeekForPrev(encoded_key);
  
  while (_iter->Valid()) {
    Slice current_user_key = ExtractUserKey(_iter->key());
    int cmp = _user_comparator->Compare(current_user_key, target_user_key);
    if (cmp <= 0) {
      break;
    }
    _iter->Prev();
  }
}

}  // namespace ROCKSDB_NAMESPACE