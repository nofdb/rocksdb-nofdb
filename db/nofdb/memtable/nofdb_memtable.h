#ifndef NOFDB_MEMTABLE_H
#define NOFDB_MEMTABLE_H

#include "db/memtable.h"
#include "db/write_batch_internal.h"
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
                const size_t buffer_size);
  ~NoFDBMemtable();
  Status Write(const WriteOptions& options, WriteBatch* updates);
  Status Put(const WriteOptions& options, const Slice& key,
             const Slice& value, SequenceNumber sequence);
  Status PutBatch(const WriteOptions& options, const NoFDBPutRecord* records,
                  size_t record_count);
  bool Get(const ReadOptions& options, const LookupKey& key, std::string* value,
           Status* s, SequenceNumber* seq = nullptr);
  bool ShouldScheduleFlush();
  InternalIterator* NewIterator(const ReadOptions& options = ReadOptions());

  // not thread safe
  inline uint64_t GetInternalSize() {
    return this->_mem->GetMemTable()->get_data_size();
  }

  inline ColumnFamilyMemTables* GetColumnFamilyMemTable(){ return _mem; }
  port::Mutex _mutex;

 private:
  // Meta
  Options _options;
  const  ImmutableOptions _ioptions;
  const size_t _write_buffer_size;
  WriteBufferManager _wb;
  // Actual in memory table
  Arena _arena;
  ColumnFamilyMemTables* _mem;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_MEMTABLE_H
