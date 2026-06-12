#ifndef NOFDB_FLATMAP_CACHE_H
#define NOFDB_FLATMAP_CACHE_H

#include "db/dbformat.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/nofdb_config_default.h"
#include "rocksdb/cache.h"
#include "rocksdb/status.h"

#include <unordered_map>
#include <functional>
#include <iostream>
#include <optional>
#include <mutex>
#include <butil/containers/flat_map.h>

namespace ROCKSDB_NAMESPACE {

#define FLATMAP_FIND_VALUE 1
#define FLATMAP_NOT_FOUND 0
#define FLATMAP_DELETED -1

#define FLATMAP_MIN_SPDK_READ_SIZE 4096

template<typename K, typename V>
struct CacheNode {
  K key;
  V value;
  bool exist_in_lru;
  CacheNode* node_prev;
  CacheNode* node_next;

  CacheNode(const K& k, const V& v);
};

struct KVCacheLockFree {
  void lock();
  void unlock();
};

struct KVCacheWithLock {
  std::mutex mtx;
  void lock();
  void unlock();
};

template<typename K, typename V, typename LockPolicy = KVCacheLockFree>
class LRUKVCache {
public:
  LRUKVCache(uint64_t cap);
  ~LRUKVCache();

  int put(const K& key, const V& value);
  int get(const K& key, V& value);
  int erase(const K& key);

private:
  LockPolicy lock_policy;
  butil::FlatMap<K, CacheNode<K, V>*> hash_table;
  CacheNode<K, V>* lru_head, *lru_tail;  
  const size_t lru_cap;  
  size_t lru_size;
  bool _is_init;

  void removeFromList(CacheNode<K, V>* node);
  void moveToHead(CacheNode<K, V>* node);
  void addToHead(CacheNode<K, V>* node);
  void clearList(CacheNode<K, V>* head, CacheNode<K, V>* tail);
};

template <typename K, typename V, typename LockPolicy = KVCacheLockFree>
class TLKVCache {
public:
    TLKVCache(uint64_t l1_cap, uint64_t l2_cap);
    ~TLKVCache();

    int put(const K& key, const V& value);
    int get(const K& key, V*& value);
    int erase(const K& key);

private:
    LockPolicy lock_policy;
    butil::FlatMap<K, CacheNode<K, V>*> hash_table;

    CacheNode<K, V>* fifo_head;
    CacheNode<K, V>* fifo_tail;
    CacheNode<K, V>* lru_head;
    CacheNode<K, V>* lru_tail;
    const size_t fifo_cap, lru_cap;
    size_t fifo_size, lru_size;
    bool _is_init;

    void removeFromList(CacheNode<K, V>* node);
    void moveToHead(CacheNode<K, V>* node);
    void addToHead(CacheNode<K, V>* node);
    void clearList(CacheNode<K, V>* head, CacheNode<K, V>* tail);
};

class NoFDBFlatMapCache {
public:
    NoFDBFlatMapCache(uint8_t whoami, uint64_t lba_size, 
                      const Comparator* comparator, 
                      uint32_t key_range_num, uint64_t default_l1_cap, uint64_t default_l2_cap);
    ~NoFDBFlatMapCache();

    Status Get(const Slice& key, std::string* value, EntryStatus* status);
    int LookupValueLocation(const Slice& key, NoFDBReadValueLocation* out);
    int FindValue(const Slice& key, std::string* value);
    Status InsertCache(SSTableIndexCompressed* iterator);

private:
    NoFClient* _nof_client;
    const Comparator* _comparator;
    uint64_t _lba_size;
    uint32_t _key_range_num;
#ifdef USE_TLKVCACHE
    std::vector<TLKVCache<std::string, IndexValueMap, KVCacheWithLock>*> _cache_n;
#else
    std::vector<LRUKVCache<std::string, IndexValueMap, KVCacheWithLock>*> _cache_n;
#endif

};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_FLATMAP_CACHE_H
