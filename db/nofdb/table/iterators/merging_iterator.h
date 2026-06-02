#ifndef STORAGE_NOFDB_TABLE_MERGER_H_
#define STORAGE_NOFDB_TABLE_MERGER_H_
#include "rocksdb/comparator.h"
#include "rocksdb/iterator.h"

namespace ROCKSDB_NAMESPACE {

// Return an iterator that provided the union of the data in
// children[0,n-1].  Takes ownership of the child iterators and
// will delete them when the result iterator is deleted.
//
// The result does no duplicate suppression.  I.e., if a particular
// key is present in K child iterators, it will be yielded K times.
//
// REQUIRES: n >= 0
Iterator* NewMergingIterator(const Comparator* comparator, Iterator** children,
                             int n);
                             
}  // namespace ROCKSDB_NAMESPACE

#endif  // STORAGE_NOFDB_TABLE_MERGER_H_
