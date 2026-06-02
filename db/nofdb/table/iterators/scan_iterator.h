#ifndef STORAGE_NOFDB_TABLE_MERGER_H_
#define STORAGE_NOFDB_TABLE_MERGER_H_
#include "rocksdb/comparator.h"
#include "rocksdb/iterator.h"
#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {

Iterator* ScanNewMergingIterator(const Comparator* comparator, Iterator** children, int n, int memtable_iterator_num, SequenceNumber sequence);
                             
}  // namespace ROCKSDB_NAMESPACE

#endif  // STORAGE_NOFDB_TABLE_MERGER_H_
