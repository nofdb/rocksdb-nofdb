#ifndef NOFDB_LN_SSTABLE_H
#define NOFDB_LN_SSTABLE_H

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBLNSSTable : public NoFDBSSTable 
{
 public:
  NoFDBLNSSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info, NoFDBSSTableAllocator *sstable_allocator);
  ~NoFDBLNSSTable();

  NoFDBSSTableBuilder* NewBuilder(SSMetaData* meta) override;
  NoFDBSSTableBuilder* NewLNBuilder(SSMetaData* meta);
  Iterator* NewIterator(const SSMetaData& meta, const Comparator* cmp) override;
  Iterator* NewIteratorForIndexCache(const SSMetaData& meta, const Comparator* cmp) override;
  Status GetNewIterators(const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators) override;
  Status Get(const InternalKeyComparator& icmp, const Slice& key,
             std::string* value, const SSMetaData& meta,
             EntryStatus* entry) override;
  Status BatchRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, char* data, bool is_complete);
  Status ReadSSTable(Slice* sstable, const SSMetaData& meta) override;
  Status GetReadSSTables(Slice* sstable, const std::vector<SSMetaData*>& sstable_metas);
  Status WriteSSTable(const Slice& content, SSMetaData* meta, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) override;
  Status WriteSSTable(const Slice& content, SSMetaData* meta ,uint8_t writer, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr);
  Status WriteSSTable(const Slice& content, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) override;
  Status WriteSSTable(const Slice& content, SSMetaData* meta, uint8_t writer, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr);
  // Status Recover() override;
  // Status Recover(const std::string& from);
  // std::string Encode();

  inline NoFDBDiagnostics GetDiagnostics() const override
  {
    // struct NoFDBDiagnostics diag = {
    //     .name_ = "LN",
    //     .bytes_written_ = log_.GetBytesWritten(),
    //     .append_operations_counter_ = log_.GetAppendOperationsCounter(),
    //     .bytes_read_ = log_.GetBytesRead(),
    //     .read_operations_counter_ = log_.GetReadOperationsCounter(),
    //     .zones_erased_counter_ = log_.GetZonesResetCounter(),
    //     .zones_erased_ = log_.GetZonesReset(),
    //     .append_operations_ = log_.GetAppendOperations()};
    return {};
  }

 private:
  uint8_t request_read_queue();
  void release_read_queue(uint8_t reader);

  port::Mutex mutex_;  // find a way to remove the mutex...
  port::CondVar cv_;
  std::array<uint8_t, NoFDBConfig::number_of_concurrent_LN_readers> read_queue_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_LN_SSTABLE_H
