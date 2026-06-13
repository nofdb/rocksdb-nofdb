#include "db/nofdb/memtable/nofdb_memtable.h"

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/merge_context.h"
#include "db/nofdb/utils/nofdb_logger.h"

#include "options/cf_options.h"
#include "table/internal_iterator.h"
#include "nofdb_memtable.h"

namespace ROCKSDB_NAMESPACE {

NoFDBMemtable::NoFDBMemtable(const DBOptions& db_options,
                             const InternalKeyComparator& ikc,
                             const size_t buffer_size)
    : _options(db_options, ColumnFamilyOptions()),
      _ioptions(_options),
      _write_buffer_size(buffer_size),
      _wb(buffer_size),
      _arena(){
  _options.write_buffer_size = _write_buffer_size;
  MutableCFOptions cfopts = MutableCFOptions(_options);
  // reuse the memtable implementation of rocksdb
  _mem = new ColumnFamilyMemTablesDefault(
    new MemTable(ikc, _ioptions, cfopts, &_wb, kMaxSequenceNumber, 0 /* column_family_id */));
  _mem->GetMemTable()->Ref();
}

NoFDBMemtable::~NoFDBMemtable() {
  _mem->GetMemTable()->Unref();
  delete _mem->GetMemTable();
  delete _mem;
}

Status NoFDBMemtable::Write(const WriteOptions& options, WriteBatch* updates) 
{
  return WriteBatchInternal::InsertInto(updates, this->_mem, nullptr, nullptr, false, 0, nullptr, true);
}

Status NoFDBMemtable::Put(const WriteOptions& options, const Slice& key,
                          const Slice& value, SequenceNumber sequence) {
  (void)options;
  MemTablePostProcessInfo post_process_info;
  Status status = _mem->GetMemTable()->Add(
      sequence, kTypeValue, key, value, nullptr, true, &post_process_info);
  if (status.ok()) {
    _mem->GetMemTable()->BatchPostProcess(post_process_info);
  }
  return status;
}

Status NoFDBMemtable::PutBatch(const WriteOptions& options,
                               const NoFDBPutRecord* records,
                               size_t record_count) {
  (void)options;
  if (records == nullptr || record_count == 0) {
    return Status::InvalidArgument("invalid NoFDB memtable put batch");
  }
  MemTablePostProcessInfo post_process_info;
  for (size_t i = 0; i < record_count; ++i) {
    Status status = _mem->GetMemTable()->Add(
        records[i].sequence, kTypeValue, records[i].key, records[i].value,
        nullptr, true, &post_process_info);
    if (!status.ok()) {
      if (post_process_info.num_entries != 0 ||
          post_process_info.data_size != 0 ||
          post_process_info.num_deletes != 0) {
        _mem->GetMemTable()->BatchPostProcess(post_process_info);
      }
      return status;
    }
  }
  _mem->GetMemTable()->BatchPostProcess(post_process_info);
  return Status::OK();
}

bool NoFDBMemtable::Get(const ReadOptions& options, const LookupKey& lkey,
                        std::string* value, Status* s, SequenceNumber* seq) 
{
  ReadOptions roptions;
  SequenceNumber max_covering_tombstone_seq = 0;
  MergeContext merge_context;
  return _mem->GetMemTable()->Get(lkey, value, /*timestamp=*/nullptr, s,
                                  &merge_context, &max_covering_tombstone_seq,
                                  seq, roptions);
}

bool NoFDBMemtable::ShouldScheduleFlush() {
  // Use logical payload bytes for the foreground flush threshold. RocksDB's
  // ApproximateMemoryUsage() includes arena/rep allocation and can be larger
  // than an empty NoFDB memtable's write budget.
  size_t current_size = _mem->GetMemTable()->get_data_size() * 1.2;
  size_t allowed_size = _write_buffer_size;
  return current_size > allowed_size;
}

InternalIterator* NoFDBMemtable::NewIterator(const ReadOptions& options) {
  return _mem->GetMemTable()->NewIterator(options, &_arena);
}

}  // namespace ROCKSDB_NAMESPACE
