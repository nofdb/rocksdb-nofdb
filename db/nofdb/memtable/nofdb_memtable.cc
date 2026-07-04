#include "db/nofdb/memtable/nofdb_memtable.h"

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/merge_context.h"
#include "db/nofdb/utils/nofdb_logger.h"

#include "options/cf_options.h"
#include "table/internal_iterator.h"
#include "nofdb_memtable.h"

namespace ROCKSDB_NAMESPACE {

namespace {

uint64_t NoFDBLogicalMemtableBytes(const Slice& key, const Slice& value,
                                   bool deletion) {
  // Foreground flush scheduling should follow logical payload growth, not the
  // allocator-specific RocksDB memtable estimate. The small fixed term covers
  // sequence/type/internal-key overhead well enough for a scheduling threshold.
  constexpr uint64_t kRecordOverheadBytes = 32;
  return key.size() + (deletion ? 0 : value.size()) + kRecordOverheadBytes;
}

}  // namespace

NoFDBMemtable::NoFDBMemtable(const DBOptions& db_options,
                             const InternalKeyComparator& ikc,
                             const size_t target_size_bytes)
    : _options(db_options, ColumnFamilyOptions()),
      _ioptions(_options),
      _target_size_bytes(target_size_bytes),
      _wb(target_size_bytes),
      _arena(){
  _options.write_buffer_size = _target_size_bytes;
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

Status NoFDBMemtable::Put(const WriteOptions& options, const Slice& key,
                          const Slice& value, SequenceNumber sequence) {
  (void)options;
  Status status = _mem->GetMemTable()->Add(sequence, kTypeValue, key, value,
                                           nullptr, false, nullptr);
  if (status.ok()) {
    _logical_data_size_bytes.fetch_add(
        NoFDBLogicalMemtableBytes(key, value, false), std::memory_order_relaxed);
  }
  return status;
}

Status NoFDBMemtable::Delete(const WriteOptions& options, const Slice& key,
                             SequenceNumber sequence) {
  (void)options;
  Status status = _mem->GetMemTable()->Add(sequence, kTypeDeletion, key,
                                           Slice(), nullptr, false, nullptr);
  if (status.ok()) {
    _logical_data_size_bytes.fetch_add(
        NoFDBLogicalMemtableBytes(key, Slice(), true), std::memory_order_relaxed);
  }
  return status;
}

Status NoFDBMemtable::ApplyBatch(const WriteOptions& options,
                                 const NoFDBPutRecord* records,
                                 size_t record_count) {
  (void)options;
  if (records == nullptr || record_count == 0) {
    return Status::InvalidArgument("invalid NoFDB memtable op batch");
  }
  // NoFDB's owner runtime serializes foreground writes for each owner. Use the
  // synchronous MemTable insertion path so a successful write is immediately
  // visible to foreground reads and immutable flush iterators.
  for (size_t i = 0; i < record_count; ++i) {
    const auto value_type =
        records[i].type == NoFDBForegroundOpType::kDelete ? kTypeDeletion
                                                          : kTypeValue;
    const Slice value =
        records[i].type == NoFDBForegroundOpType::kDelete ? Slice()
                                                          : records[i].value;
    Status status = _mem->GetMemTable()->Add(
        records[i].sequence, value_type, records[i].key, value, nullptr, false,
        nullptr);
    if (!status.ok()) {
      return status;
    }
    _logical_data_size_bytes.fetch_add(
        NoFDBLogicalMemtableBytes(records[i].key, value,
                                  records[i].type ==
                                      NoFDBForegroundOpType::kDelete),
        std::memory_order_relaxed);
  }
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
  // Use NoFDB's own logical payload accounting for the foreground flush
  // threshold. RocksDB's get_data_size() can remain too small for this custom
  // MemTable construction path, which prevents flush/seal and eventually
  // stalls WAL rotation under sustained writes.
  const uint64_t current_size =
      _logical_data_size_bytes.load(std::memory_order_relaxed);
  size_t allowed_size = _target_size_bytes;
  return current_size > allowed_size;
}

void NoFDBMemtable::MarkImmutable() {
  _mem->GetMemTable()->MarkImmutable();
}

InternalIterator* NoFDBMemtable::NewIterator(const ReadOptions& options) {
  return _mem->GetMemTable()->NewIterator(options, &_arena);
}

}  // namespace ROCKSDB_NAMESPACE
