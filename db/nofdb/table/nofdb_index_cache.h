#ifndef NOFDB_INDEX_CACHE_H
#define NOFDB_INDEX_CACHE_H

#include <memory>

#include "db/dbformat.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "rocksdb/cache.h"
#include "rocksdb/iterator.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBIndexCache {
  friend class TableCacheIterator;
public:
  NoFDBIndexCache(const Options& options, const InternalKeyComparator& icmp,
                const size_t entries, NoFDBSSTableManager* ssmanager, uint64_t thread_num, uint8_t whoami);
  NoFDBIndexCache(const NoFDBIndexCache&) = delete;
  NoFDBIndexCache& operator=(const NoFDBIndexCache&) = delete;
  ~NoFDBIndexCache();

  Status Get(const ReadOptions& options, const SSMetaData& meta,
             const uint8_t level, const Slice& key, std::string* value,
             EntryStatus* status);
  Status LookupIfPresent(const SSMetaData& meta, const uint8_t level,
                         const Slice& key, NoFDBReadValueLocation* out,
                         EntryStatus* status, bool* cache_hit);
  Status InsertCache(const SSMetaData& meta, SSTableIndexCompressed* iterator);

  void Evict(const uint64_t ss_number);

private:
  Status FindCache(const SSMetaData& meta, const uint8_t level,
                    Cache::Handle** handle);

  const InternalKeyComparator icmp_;
  const Options& options_;
  std::shared_ptr<Cache> cache_;
  NoFDBSSTableManager* ssmanager_;
  uint8_t _whoami;
  uint64_t _thread_num;
  bool* _is_resource_id_used;
  NoFClient** _nof_clients;
  port::Mutex _mutex;
  port::CondVar _cond_var;
  port::Mutex _create_mutex;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_INDEX_CACHE_H
