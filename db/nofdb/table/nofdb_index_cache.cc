#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "util/coding.h"
#include "db/nofdb/table/nofdb_index_cache.h"
#include "nofdb_index_cache.h"

namespace ROCKSDB_NAMESPACE {

struct IndexCache{
    SSTableIndexCompressed* iterator;
};

static void DeleteEntry(const Slice& key, void* value) {
    IndexCache* iterator = reinterpret_cast<IndexCache*>(value);
    delete iterator->iterator;
    delete iterator;
}

ROCKSDB_NAMESPACE::NoFDBIndexCache::NoFDBIndexCache(const Options& options, const InternalKeyComparator& icmp,
        const size_t entries, NoFDBSSTableManager* ssmanager, uint64_t thread_num, uint8_t whoami) : icmp_(icmp),
        options_(options), ssmanager_(ssmanager), _whoami(whoami), _thread_num(thread_num), _cond_var(&_mutex){
    LRUCacheOptions opts;
    opts.capacity = entries;
    cache_ = NewLRUCache(opts);
    this->_nof_clients = new NoFClient*[thread_num];
    for (uint64_t i = 0; i < thread_num; i++){
#ifdef BATCH_SUBMIT
    this->_nof_clients[i] = new NoFClient(whoami, true);
#else
    this->_nof_clients[i] = new NoFClient(whoami);
#endif
    }
    this->_is_resource_id_used = new bool[thread_num];
    for (uint64_t i = 0; i < thread_num; i++){
        this->_is_resource_id_used[i] = false;
    }
}

NoFDBIndexCache::~NoFDBIndexCache(){
    for (uint64_t i = 0; i < _thread_num; i++){
        delete this->_nof_clients[i];
    }
    delete[] this->_nof_clients;
    delete[] this->_is_resource_id_used;
    cache_.reset(); 
}

Status NoFDBIndexCache::Get(const ReadOptions& options, const SSMetaData& meta,
                            const uint8_t level, const Slice& key,
                            std::string* value, EntryStatus* status){
    Cache::Handle* handle = nullptr;
    Status function_status = FindCache(meta, level, &handle);
    if(function_status.ok()){
        IndexCache* iterator = reinterpret_cast<IndexCache*>(cache_->Value(handle));
        SSTableIndexCompressed* it = iterator->iterator;
        uint64_t client_index = _thread_num;
        {
            MutexLock l(&_mutex);
            while (true){
                for (uint64_t i = 0; i < _thread_num; ++i){
                    if (!_is_resource_id_used[i]){
                        _is_resource_id_used[i] = true;
                        client_index = i;
                        break;
                    }
                }
                if (client_index < _thread_num){
                    break;
                }
                _cond_var.Wait();
            }
        }
        NoFClient* client = _nof_clients[client_index];
        int judge = it->FindValue(key, value, client);
        {
            MutexLock l(&_mutex);
            _is_resource_id_used[client_index] = false;
            _cond_var.Signal();
        }
        if(judge == FIND_VALUE){
            *status = EntryStatus::found;
        }else if(judge == DELETED){
            *status = EntryStatus::deleted;
        }else if(judge == NOT_FOUND){
            *status = EntryStatus::notfound;
        }
        cache_->Release(handle);
    }
    return function_status;
}

Status NoFDBIndexCache::LookupIfPresent(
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
    }
  } else if (status != nullptr) {
    *status = EntryStatus::notfound;
  }
  cache_->Release(handle);
  return Status::OK();
}

Status NoFDBIndexCache::InsertCache(const SSMetaData& meta, SSTableIndexCompressed* iterator){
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
            status = cache_->Insert(key, index_entry, NoFDBConfig::index_cache_weight, &DeleteEntry, &handle);

            if (!status.ok()) {
                delete index_entry->iterator;
                delete index_entry;
                handle = nullptr;
                return status;
            }
        }
    }
    cache_->Release(handle);
    return status;
}

void NoFDBIndexCache::Evict(const uint64_t ss_number){
    char buf[sizeof(ss_number)];
    EncodeFixed64(buf, ss_number);
    cache_->Erase(Slice(buf, sizeof(buf)));
}

Status NoFDBIndexCache::FindCache(const SSMetaData& meta, const uint8_t level,
                                  Cache::Handle** handle) {
  Status status;
  char buf[sizeof(meta.version_no)];
  EncodeFixed64(buf, meta.version_no);
  Slice key(buf, sizeof(buf));
  *handle = cache_->Lookup(key);
  if (*handle == nullptr) {
    MutexLock l(&_create_mutex);
    
    *handle = cache_->Lookup(key);
    if (*handle == nullptr) {
      SSTableIndexCompressed* iterator = static_cast<SSTableIndexCompressed*>(ssmanager_->NewIteratorForIndexCache(level, meta, icmp_.user_comparator()));
      IndexCache* index_entry = new IndexCache();
      index_entry->iterator = iterator;
      status = cache_->Insert(key, index_entry, NoFDBConfig::index_cache_weight, &DeleteEntry, handle);
      
      if (!status.ok()) {
        delete index_entry->iterator;
        delete index_entry;
        *handle = nullptr;
        return status;
      }
    }
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
