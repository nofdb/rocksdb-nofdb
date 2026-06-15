#ifndef NOFDB_SSTABLE_BUILD_CONTEXT_H
#define NOFDB_SSTABLE_BUILD_CONTEXT_H

#include <cstdint>
#include <string>
#include <vector>

#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/table/nofdb_sstable_async_io.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBSSTableBuildContext {
 public:
  NoFDBSSTableBuildContext();

  Status Reset(SSMetaData* meta, char* buffer, uint64_t capacity,
               uint64_t alignment, NoFIOEngineSource source);
  uint64_t EstimateSizeImpact(const Slice& key, const Slice& value) const;
  bool WouldExceed(const Slice& key, const Slice& value,
                   uint64_t max_table_bytes) const;
  Status Apply(const Slice& key, const Slice& value);
  Status Finalize(NoFDBSSTableWriteDescriptor* desc);
  void Abandon();

  uint64_t body_size() const { return body_size_; }
  uint64_t kv_count() const { return kv_count_; }

 private:
  Status EnsureWritable(uint64_t bytes_to_append) const;
  void AppendVarint32(uint32_t value);
  void AppendBytes(const char* data, uint64_t bytes);

  SSMetaData* meta_ = nullptr;
  char* buffer_ = nullptr;
  uint64_t capacity_ = 0;
  uint64_t alignment_ = 0;
  uint64_t body_size_ = 0;
  uint64_t kv_count_ = 0;
  uint32_t restart_counter_ = 0;
  bool started_ = false;
  bool finalized_ = false;
  NoFIOEngineSource source_ = NoFIOEngineSource::Unknown;
  std::string last_key_;
  std::vector<uint64_t> restart_offsets_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_BUILD_CONTEXT_H
