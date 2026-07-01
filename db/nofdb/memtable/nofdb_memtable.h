#ifndef NOFDB_MEMTABLE_H
#define NOFDB_MEMTABLE_H

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/ref_counter.h"

#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/write_buffer_manager.h"
#include "table/internal_iterator.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBMemtable : public RefCounter {
  friend class MemComparatorWrapper;
 public:
  NoFDBMemtable(const DBOptions& options, const InternalKeyComparator& ikc,
                const size_t target_size_bytes);
  ~NoFDBMemtable();
  Status Put(const WriteOptions& options, const Slice& key,
             const Slice& value, SequenceNumber sequence);
  Status Delete(const WriteOptions& options, const Slice& key,
                SequenceNumber sequence);
  Status ApplyBatch(const WriteOptions& options, const NoFDBPutRecord* records,
                    size_t record_count);
  bool Get(const ReadOptions& options, const LookupKey& key, std::string* value,
           Status* s, SequenceNumber* seq = nullptr);
  bool ShouldScheduleFlush();
  void MarkImmutable();
  InternalIterator* NewIterator(const ReadOptions& options = ReadOptions());

  // not thread safe
  inline uint64_t GetInternalSize() {
    return this->_mem->GetMemTable()->get_data_size();
  }
  inline uint64_t GetEntryCount() {
    return this->_mem->GetMemTable()->num_entries();
  }

  inline ColumnFamilyMemTables* GetColumnFamilyMemTable(){ return _mem; }
  port::Mutex _mutex;

 private:
  // Meta
  Options _options;
  const  ImmutableOptions _ioptions;
  const size_t _target_size_bytes;
  WriteBufferManager _wb;
  // Actual in memory table
  Arena _arena;
  ColumnFamilyMemTables* _mem;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_MEMTABLE_H
