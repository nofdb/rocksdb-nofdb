#ifndef NOFDB_SSTABLE_CACHE_H
#define NOFDB_SSTABLE_CACHE_H

#include <memory>

#include "db/dbformat.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "rocksdb/cache.h"
#include "rocksdb/iterator.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

// Necessary at the moment...
// TODO: we do not want to lock on a iterator preferably.
// This is at the moment necessary because of a design flaw.
struct LockedIterator{
  port::Mutex mutex_;
  Iterator* it;
};

class NoFDBTableCache {
  friend class TableCacheIterator;
public:
  NoFDBTableCache(const Options& options, const InternalKeyComparator& icmp,
                const size_t entries, NoFDBSSTableManager* ssmanager);
  NoFDBTableCache(const NoFDBTableCache&) = delete;
  NoFDBTableCache& operator=(const NoFDBTableCache&) = delete;
  ~NoFDBTableCache();

  Iterator* NewIterator(const ReadOptions& options, const SSMetaData& meta,
    const uint8_t level, NoFDBSSTable** tableptr = nullptr);

  Status Get(const ReadOptions& options, const SSMetaData& meta,
             const uint8_t level, const Slice& key, std::string* value,
             EntryStatus* status);
  Status LookupIfPresent(const SSMetaData& meta, const uint8_t level,
                         const Slice& key, NoFDBReadValueLocation* out,
                         EntryStatus* status, bool* cache_hit);

  void Evict(const uint64_t ss_number);

private:
  Status FindCache(const SSMetaData& meta, const uint8_t level,
                    Cache::Handle** handle);

  const InternalKeyComparator icmp_;
  const Options& options_;
  std::shared_ptr<Cache> cache_;
  NoFDBSSTableManager* ssmanager_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_CACHE_H
