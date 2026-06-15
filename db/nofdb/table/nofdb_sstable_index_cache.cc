#include "db/nofdb/table/nofdb_sstable_index_cache.h"

#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

struct IndexCache{
    SSTableIndexCompressed* iterator;
};

static void DeleteEntry(const Slice& key, void* value) {
    IndexCache* iterator = reinterpret_cast<IndexCache*>(value);
    delete iterator->iterator;
    delete iterator;
}

NoFDBSSTableIndexCache::NoFDBSSTableIndexCache(const size_t entries) {
    LRUCacheOptions opts;
    opts.capacity = entries;
    cache_ = NewLRUCache(opts);
}

NoFDBSSTableIndexCache::~NoFDBSSTableIndexCache(){
    cache_.reset(); 
}

Status NoFDBSSTableIndexCache::LookupIfPresent(
    const SSMetaData& meta, const uint8_t level, const Slice& key,
    NoFDBReadValueLocation* out, EntryStatus* status, bool* cache_hit) {
  (void)level;
  if (cache_hit != nullptr) {
    *cache_hit = false;
  }
  if (status != nullptr) {
    *status = EntryStatus::notfound;
  }
  if (out != nullptr) {
    *out = NoFDBReadValueLocation();
  }

  char buf[sizeof(meta.version_no)];
  EncodeFixed64(buf, meta.version_no);
  Cache::Handle* handle = cache_->Lookup(Slice(buf, sizeof(buf)));
  if (handle == nullptr) {
    return Status::OK();
  }
  if (cache_hit != nullptr) {
    *cache_hit = true;
  }

  IndexCache* iterator = reinterpret_cast<IndexCache*>(cache_->Value(handle));
  SSTableIndexCompressed* it = iterator->iterator;
  IndexValueMap location;
  int judge = it->LookupValueLocation(key, &location);
  if (judge == FIND_VALUE) {
    if (status != nullptr) {
      *status = EntryStatus::found;
    }
    if (out != nullptr) {
      out->entry_status = EntryStatus::found;
      out->internal_key = location.str_key;
      out->value_offset = location.offset_value;
      out->value_length = location.value_length;
      out->source_ss_number = meta.version_no;
      out->source_level = level;
#ifdef USE_TLKVCACHE
      if (!location.str_value.empty()) {
        out->has_cached_value = true;
        out->cached_value = location.str_value;
      }
#endif
    }
  } else if (judge == DELETED) {
    if (status != nullptr) {
      *status = EntryStatus::deleted;
    }
    if (out != nullptr) {
      out->entry_status = EntryStatus::deleted;
      out->internal_key = location.str_key;
      out->source_ss_number = meta.version_no;
      out->source_level = level;
    }
  } else if (status != nullptr) {
    *status = EntryStatus::notfound;
  }
  cache_->Release(handle);
  return Status::OK();
}

Status NoFDBSSTableIndexCache::InsertCache(const SSMetaData& meta, SSTableIndexCompressed* iterator){
    Status status;
    char buf[sizeof(meta.version_no)];
    EncodeFixed64(buf, meta.version_no);
    Slice key(buf, sizeof(buf));
    Cache::Handle* handle = cache_->Lookup(key);
    if (handle == nullptr) {
        MutexLock l(&_create_mutex);
        
        handle = cache_->Lookup(key);
        if (handle == nullptr) {
            IndexCache* index_entry = new IndexCache();
            index_entry->iterator = iterator;
            status = cache_->Insert(key, index_entry, NoFDBConfig::sstable_index_cache_weight, &DeleteEntry, &handle);

            if (!status.ok()) {
                delete index_entry->iterator;
                delete index_entry;
                handle = nullptr;
                return status;
            }
        } else {
            delete iterator;
        }
    } else {
        delete iterator;
    }
    cache_->Release(handle);
    return status;
}

void NoFDBSSTableIndexCache::Evict(const uint64_t ss_number){
    char buf[sizeof(ss_number)];
    EncodeFixed64(buf, ss_number);
    cache_->Erase(Slice(buf, sizeof(buf)));
}

}  // namespace ROCKSDB_NAMESPACE
