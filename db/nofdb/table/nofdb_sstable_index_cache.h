#ifndef NOFDB_SSTABLE_INDEX_CACHE_H
#define NOFDB_SSTABLE_INDEX_CACHE_H

#include <memory>

#include "db/dbformat.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "port/port.h"
#include "rocksdb/cache.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBSSTableIndexCache {
public:
  explicit NoFDBSSTableIndexCache(const size_t entries);
  NoFDBSSTableIndexCache(const NoFDBSSTableIndexCache&) = delete;
  NoFDBSSTableIndexCache& operator=(const NoFDBSSTableIndexCache&) = delete;
  ~NoFDBSSTableIndexCache();

  Status LookupIfPresent(const SSMetaData& meta, const uint8_t level,
                         const Slice& key, NoFDBReadValueLocation* out,
                         EntryStatus* status, bool* cache_hit);
  Status InsertCache(const SSMetaData& meta, SSTableIndexCompressed* iterator);

  void Evict(const uint64_t ss_number);

private:
  std::shared_ptr<Cache> cache_;
  port::Mutex _create_mutex;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_INDEX_CACHE_H
