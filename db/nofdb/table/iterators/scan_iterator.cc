// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/nofdb/table/iterators/iterator_wrapper.h"
#include "db/nofdb/table/iterators/scan_iterator.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/comparator.h"
#include "rocksdb/iterator.h"

namespace ROCKSDB_NAMESPACE {

namespace {
class ScanMergingIterator : public Iterator {
 public:
  ScanMergingIterator(const Comparator* comparator, Iterator** children, int n, int memtable_iterator_num, SequenceNumber sequence)
      : _comparator(comparator),
        _children(new IteratorWrapper[n]), 
        _n(n),
        _current(nullptr),
        _direction(kForward),
        _memtable_iterator_num(memtable_iterator_num),
        _sequence(sequence){
    for (int i = 0; i < n; i++) {
      _children[i].Set(children[i]);
    }
  }

  ~ScanMergingIterator() override{
    delete[] _children;
  }

  bool Valid() const override { return (_current != nullptr); }

  void SeekToFirst() override {
    for (int i = 0; i < _n; i++) {
      _children[i].SeekToFirst();
    }
    FindSmallest();
    _direction = kForward;
  }

  void SeekToLast() override {
    for (int i = 0; i < _n; i++) {
      _children[i].SeekToLast();
    }
    FindLargest();
    _direction = kReverse;
  }

  void Seek(const Slice& target) override {
    std::string saved_key;
    saved_key.clear();
    AppendInternalKey(&saved_key, ParsedInternalKey(target, _sequence, kValueTypeForSeek));
    for (int i = 0; i < _n; i++) {
      _children[i].Seek(saved_key);
    }
    FindSmallest();
    _direction = kForward;
  }

  void SeekForPrev(const Slice& target) override {
    Seek(target);
    Prev();
  }

  void Next() override {
    assert(Valid());

    // Ensure that all children are positioned after key().
    // If we are moving in the forward direction, it is already
    // true for all of the non-current_ children since current_ is
    // the smallest child and key() == current_->key().  Otherwise,
    // we explicitly position the non-current_ children.
    if (_direction != kForward) {
      for (int i = 0; i < _n; i++) {
        IteratorWrapper* child = &_children[i];
        if (child != _current) {
          child->Seek(key());
          if (child->Valid() &&
              _comparator->Compare(key(), child->key()) == 0) {
            child->Next();
          }
        }
      }
      _direction = kForward;
    }

    _current->Next();
    FindSmallest();
  }

  void Prev() override {
    assert(Valid());

    // Ensure that all children are positioned before key().
    // If we are moving in the reverse direction, it is already
    // true for all of the non-current_ children since current_ is
    // the largest child and key() == current_->key().  Otherwise,
    // we explicitly position the non-current_ children.
    if (_direction != kReverse) {
      for (int i = 0; i < _n; i++) {
        IteratorWrapper* child = &_children[i];
        if (child != _current) {
          child->Seek(key());
          if (child->Valid()) {
            // Child is at first entry >= key().  Step back one to be < key()
            child->Prev();
          } else {
            // Child has no entries >= key().  Position at last entry.
            child->SeekToLast();
          }
        }
      }
      _direction = kReverse;
    }

    _current->Prev();
    FindLargest();
  }

  Slice key() const override {
    assert(Valid());
    return _current->key();
  }

  Slice value() const override {
    assert(Valid());
    return _current->value();
  }

  Status status() const override {
    Status status;
    for (int i = 0; i < _n; i++) {
      status = _children[i].status();
      if (!status.ok()) {
        break;
      }
    }
    return status;
  }

 private:
  // Which direction is the iterator moving?
  enum Direction { kForward, kReverse };

  void FindSmallest();
  void FindLargest();

  // We might want to use a heap in case there are lots of children.
  // For now we use a simple array since we expect a very small number
  // of children in leveldb.
  const Comparator* _comparator;
  IteratorWrapper* _children;
  int _n;
  IteratorWrapper* _current;
  Direction _direction;
  int _memtable_iterator_num;
  SequenceNumber _sequence;
};

void ScanMergingIterator::FindSmallest() {
  IteratorWrapper* smallest = nullptr;
  for (int i = 0; i < _n; i++) {
    IteratorWrapper* child = &_children[i];
    if (child->Valid()) {
      if (smallest == nullptr) {
        smallest = child;
      } else if (_comparator->Compare(child->key(), smallest->key()) < 0) {
        smallest = child;
      }
    }
  }
  _current = smallest;
}

void ScanMergingIterator::FindLargest() {
  IteratorWrapper* largest = nullptr;
  for (int i = _n - 1; i >= 0; i--) {
    IteratorWrapper* child = &_children[i];
    if (child->Valid()) {
      if (largest == nullptr) {
        largest = child;
      } else if (_comparator->Compare(child->key(), largest->key()) > 0) {
        largest = child;
      }
    }
  }
  _current = largest;
}
}  // anonymous namespace

Iterator* ScanNewMergingIterator(const Comparator* comparator, Iterator** children, int n, int memtable_iterator_num, SequenceNumber sequence) {
  assert(n >= 0);
  if (n == 0) {
    return NewEmptyIterator();
  }else {
    return new ScanMergingIterator(comparator, children, n, memtable_iterator_num, sequence);
  }
}
}  // namespace ROCKSDB_NAMESPACE
