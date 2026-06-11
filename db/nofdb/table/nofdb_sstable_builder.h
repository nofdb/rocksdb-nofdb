#ifndef NOFDB_SSTABLE_BUILDER_H
#define NOFDB_SSTABLE_BUILDER_H

#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/table/nofdb_sstable.h"
// #include "db/nofdb/table/nofdb_l0_sstable.h"
// #include "db/nofdb/table/nofdb_ln_sstable.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBSSTable;
class SSTableIndexCompressed;

class NoFDBSSTableBuilder {
 public:
  NoFDBSSTableBuilder(NoFDBSSTable* table, SSMetaData* meta, bool use_encoding,
                 int8_t writer = -1);
  ~NoFDBSSTableBuilder();
  uint64_t EstimateSizeImpact(const Slice& key, const Slice& value) const;
  Status Apply(const Slice& key, const Slice& value);
  Status Finalise();
  Status Flush(bool is_batch_flush = false, std::vector<NoFIORequest*>* batch_ios = nullptr, bool is_submit = false, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr);
  uint64_t GetSize() const { return (uint64_t)buffer_.size(); }
  SSMetaData* GetMeta() { return meta_; }
  uint64_t GetBufferSize(){
    return this->buffer_.size();
  }

 private:
  // Used for generating the string
  bool started_;
  std::string buffer_;
  std::vector<uint32_t> kv_pair_offsets_;
  uint32_t kv_numbers_;
  uint32_t counter_;
  // Used when encoding is used
  bool use_encoding_;
  std::string last_key_;
  // References
  NoFDBSSTable* table_;
  SSMetaData* meta_;
  // force different writer
  int8_t writer_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_BUILDER_H
