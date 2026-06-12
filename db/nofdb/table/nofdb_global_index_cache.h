#ifndef NOFDB_GLOBAL_INDEX_CACHE_H
#define NOFDB_GLOBAL_INDEX_CACHE_H

#include <memory>
#include <optional>

#include "db/dbformat.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "rocksdb/cache.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE{

#define GLOBAL_FIND_VALUE 1
#define GLOBAL_NOT_FOUND 0
#define GLOBAL_DELETED -1

#define GLOBAL_MIN_SPDK_READ_SIZE 4096

class LockKeyToOffsetMap{
public:
  void insert(const std::string& key, const IndexValueMap& value, const Comparator* comparator){
    MutexLock l(&_mutex);
    auto it = map_.find(key);
    if(it != map_.end()){
      std::string now_internal_key = it->second.str_key;
      std::string new_internal_key = value.str_key;
      if(comparator->Compare(now_internal_key, new_internal_key) < 0){
        map_[key] = value;
      }
    }else{
      map_[key] = value;
    }
  }

  IndexValueMap* seek(const std::string& key){
    MutexLock l(&_mutex);
    auto it = map_.find(key);
    if (it != map_.end()){
        return &(it->second);
    }
    return nullptr;
  }

  std::optional<IndexValueMap> seek_copy(const std::string& key){
    MutexLock l(&_mutex);
    auto it = map_.find(key);
    if (it != map_.end()){
        return it->second;
    }
    return std::nullopt;
  }

  bool remove(const std::string& key){
    MutexLock l(&_mutex);
    return map_.erase(key) > 0;
  }

  size_t size(){
    MutexLock l(&_mutex);
    return map_.size();
  }

  void clear(){
    MutexLock l(&_mutex);
    map_.clear();
  }

  void reserve(size_t capacity){
    MutexLock l(&_mutex);
    map_.reserve(capacity);
  }

  bool contains(const std::string& key){
    MutexLock l(&_mutex);
    return map_.find(key) != map_.end();
  }
private:
  std::unordered_map<std::string, IndexValueMap> map_;
  port::Mutex _mutex;
};

class NoFDBGlobalIndexCache{
public:
    NoFDBGlobalIndexCache(uint8_t whoami, uint64_t lba_size, const Comparator* comparator);
    ~NoFDBGlobalIndexCache();
    Status Get(const Slice& key, std::string* value, EntryStatus* status);
    int LookupValueLocation(const Slice& key, NoFDBReadValueLocation* out);
    int FindValue(const Slice& key, std::string* value);
    Status InsertCache(SSTableIndexCompressed* iterator);

    LockKeyToOffsetMap _index;
private:
    NoFClient* _nof_client;
    const Comparator* _comparator;
    uint64_t _lba_size;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_GLOBAL_INDEX_CACHE_H
