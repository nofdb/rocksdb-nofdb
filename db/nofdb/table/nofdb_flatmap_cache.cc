#include "nofdb_flatmap_cache.h"

namespace ROCKSDB_NAMESPACE {

template<typename K, typename V>
CacheNode<K, V>::CacheNode(const K& k, const V& v) 
    : key(k), value(v), exist_in_lru(false), 
      node_prev(nullptr), node_next(nullptr) {}

void KVCacheLockFree::lock() {}
void KVCacheLockFree::unlock() {}

void KVCacheWithLock::lock() { mtx.lock(); }
void KVCacheWithLock::unlock() { mtx.unlock(); }

template<typename K, typename V, typename LockPolicy>
LRUKVCache<K, V, LockPolicy>::LRUKVCache(uint64_t cap) 
    : lru_cap(cap), lru_size(0), _is_init(false) {
  lru_head = new CacheNode<K, V>(K(), V());
  lru_tail = new CacheNode<K, V>(K(), V());
  lru_head->node_next = lru_tail;
  lru_tail->node_prev = lru_head;
}

template<typename K, typename V, typename LockPolicy>
LRUKVCache<K, V, LockPolicy>::~LRUKVCache() {
  clearList(lru_head, lru_tail);
  delete lru_head;
  delete lru_tail;
}

template<typename K, typename V, typename LockPolicy>
int LRUKVCache<K, V, LockPolicy>::put(const K& key, const V& value) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it != nullptr) {
    CacheNode<K, V>* node = *it;
    node->value = value;
    moveToHead(node);
  } else {
    CacheNode<K, V>* newNode = new CacheNode<K, V>(key, value);
    hash_table[key] = newNode;
    addToHead(newNode);
    if (lru_size > lru_cap) {
      CacheNode<K, V>* tail = lru_tail->node_prev;
      removeFromList(tail);
      hash_table.erase(tail->key);
      delete tail;
    }
  }
  lock_policy.unlock();
  return 0;
}

template<typename K, typename V, typename LockPolicy>
int LRUKVCache<K, V, LockPolicy>::get(const K& key, V& value) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it == nullptr) {
    lock_policy.unlock();
    return -1;
  }
  CacheNode<K, V>* node = *it;
  moveToHead(node);
  value = node->value;
  lock_policy.unlock();
  return 0;
}

template<typename K, typename V, typename LockPolicy>
int LRUKVCache<K, V, LockPolicy>::erase(const K& key) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it != nullptr) {
    CacheNode<K, V>* node = *it;
    removeFromList(node);
    hash_table.erase(key);
    delete node;
  }
  lock_policy.unlock();
  return 0;
}

template<typename K, typename V, typename LockPolicy>
void LRUKVCache<K, V, LockPolicy>::removeFromList(CacheNode<K, V>* node) {
  node->node_prev->node_next = node->node_next;
  node->node_next->node_prev = node->node_prev;
  --lru_size;
}

template<typename K, typename V, typename LockPolicy>
void LRUKVCache<K, V, LockPolicy>::moveToHead(CacheNode<K, V>* node) {
  removeFromList(node);
  addToHead(node);
}

template<typename K, typename V, typename LockPolicy>
void LRUKVCache<K, V, LockPolicy>::addToHead(CacheNode<K, V>* node) {
  node->node_next = lru_head->node_next;
  lru_head->node_next->node_prev = node;
  lru_head->node_next = node;
  node->node_prev = lru_head;
  ++lru_size;
}

template<typename K, typename V, typename LockPolicy>
void LRUKVCache<K, V, LockPolicy>::clearList(CacheNode<K, V>* head, CacheNode<K, V>* tail) {
  while (head->node_next != tail) {
    CacheNode<K, V>* node = head->node_next;
    removeFromList(node);
    hash_table.erase(node->key);
    delete node;
  }
}

template <typename K, typename V, typename LockPolicy>
void TLKVCache<K, V, LockPolicy>::removeFromList(CacheNode<K, V>* node) {
  node->node_prev->node_next = node->node_next;
  node->node_next->node_prev = node->node_prev;
  if (node->exist_in_lru) --lru_size;
  else --fifo_size;
}

template <typename K, typename V, typename LockPolicy>
void TLKVCache<K, V, LockPolicy>::moveToHead(CacheNode<K, V>* node) {
  removeFromList(node);
  addToHead(node);
}

template <typename K, typename V, typename LockPolicy>
void TLKVCache<K, V, LockPolicy>::addToHead(CacheNode<K, V>* node) {
  if (node->exist_in_lru) {
    node->node_next = lru_head->node_next;
    lru_head->node_next->node_prev = node;
    lru_head->node_next = node;
    node->node_prev = lru_head;
    ++lru_size;
  } else {
    node->node_next = fifo_head->node_next;
    fifo_head->node_next->node_prev = node;
    fifo_head->node_next = node;
    node->node_prev = fifo_head;
    ++fifo_size;
  }
}

template <typename K, typename V, typename LockPolicy>
TLKVCache<K, V, LockPolicy>::TLKVCache(uint64_t l1_cap, uint64_t l2_cap)
  : fifo_cap(l1_cap), lru_cap(l2_cap), fifo_size(0), lru_size(0), _is_init(false) {
  fifo_head = new CacheNode<K, V>(K(), V());
  fifo_tail = new CacheNode<K, V>(K(), V());
  fifo_head->node_next = fifo_tail;
  fifo_tail->node_prev = fifo_head;

  lru_head = new CacheNode<K, V>(K(), V());
  lru_tail = new CacheNode<K, V>(K(), V());
  lru_head->node_next = lru_tail;
  lru_tail->node_prev = lru_head;

}

template <typename K, typename V, typename LockPolicy>
TLKVCache<K, V, LockPolicy>::~TLKVCache() {
  clearList(fifo_head, fifo_tail);
  delete fifo_head;
  delete fifo_tail;
  clearList(lru_head, lru_tail);
  delete lru_head;
  delete lru_tail;
}

template <typename K, typename V, typename LockPolicy>
int TLKVCache<K, V, LockPolicy>::put(const K& key, const V& value) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(fifo_cap + lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it != nullptr) {
    CacheNode<K, V>* node = *it;
    node->value = value;
    moveToHead(node);
  } else {
    CacheNode<K, V>* newNode = new CacheNode<K, V>(key, value);
    hash_table[key] = newNode;
    addToHead(newNode);
    if (fifo_size > fifo_cap) {
      CacheNode<K, V>* tail = fifo_tail->node_prev;
      removeFromList(tail);
      hash_table.erase(tail->key);
      delete tail;
    }
  }
  lock_policy.unlock();
  return 0;
}

template <typename K, typename V, typename LockPolicy>
int TLKVCache<K, V, LockPolicy>::get(const K& key, V*& value) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(fifo_cap + lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it == nullptr) {
    lock_policy.unlock();
    return -1;
  }

  CacheNode<K, V>* node = *it;
  if (!node->exist_in_lru) {
    removeFromList(node);
    node->exist_in_lru = true;
    addToHead(node);
    if (lru_size > lru_cap) {
      CacheNode<K, V>* tail = lru_tail->node_prev;
      removeFromList(tail);
      tail->exist_in_lru = false;
      addToHead(tail);
      
      // 先淘汰到 fifo, 然后再根据 fifo 大小决定是否淘汰
      if (fifo_size > fifo_cap) {
        CacheNode<K, V>* tail2 = fifo_tail->node_prev;
        removeFromList(tail2);
        hash_table.erase(tail2->key);
        delete tail2;
      }
    }
  } else {
    moveToHead(node);
  }
  value = &(node->value);
  lock_policy.unlock();
  return 0;
}

template <typename K, typename V, typename LockPolicy>
int TLKVCache<K, V, LockPolicy>::erase(const K& key) {
  lock_policy.lock();
  if (!_is_init) {
    _is_init = true;
    hash_table.init(fifo_cap + lru_cap);
  }
  auto it = hash_table.seek(key);
  if (it != nullptr) {
    CacheNode<K, V>* node = *it;
    removeFromList(node);
    hash_table.erase(key);
    delete node;
  }
  lock_policy.unlock();
  return 0;
}

template <typename K, typename V, typename LockPolicy>
void TLKVCache<K, V, LockPolicy>::clearList(CacheNode<K, V>* head, CacheNode<K, V>* tail) {
  while (head->node_next != tail) {
    CacheNode<K, V>* node = head->node_next;
    removeFromList(node);
    hash_table.erase(node->key);
    delete node;
  }
}

NoFDBFlatMapCache::NoFDBFlatMapCache(uint8_t whoami, uint64_t lba_size, 
                                     const Comparator* comparator, 
                                     uint32_t key_range_num, uint64_t default_l1_cap, uint64_t default_l2_cap) 
    : _comparator(comparator), _lba_size(lba_size), _key_range_num(key_range_num) {
  this->_nof_client = new NoFClient(whoami, true);
  _cache_n.resize(_key_range_num);
  for (uint32_t i = 0; i < _key_range_num; ++i) {
#ifdef USE_TLKVCACHE
    _cache_n[i] = new TLKVCache<std::string, IndexValueMap, KVCacheWithLock>(default_l1_cap, default_l2_cap);
#else
    _cache_n[i] = new LRUKVCache<std::string, IndexValueMap, KVCacheWithLock>(default_l1_cap);
#endif
  }
}

NoFDBFlatMapCache::~NoFDBFlatMapCache() {
  for (uint32_t i = 0; i < _key_range_num; ++i) {
    delete _cache_n[i];
  }
  delete this->_nof_client;
}

Status NoFDBFlatMapCache::Get(const Slice& key, std::string* value, EntryStatus* status) {
  Status function_status = Status::OK();
  int judge = this->FindValue(key, value);
  if(judge == FLATMAP_FIND_VALUE) {
    *status = EntryStatus::found;
  } else if(judge == FLATMAP_DELETED) {
    *status = EntryStatus::deleted;
  } else if(judge == FLATMAP_NOT_FOUND) {
    *status = EntryStatus::notfound;
  }
  return function_status;
}

int NoFDBFlatMapCache::LookupValueLocation(const Slice& key,
                                           NoFDBReadValueLocation* out) {
  if (out != nullptr) {
    *out = NoFDBReadValueLocation();
  }
  Slice target_ptr_stripped = ExtractUserKey(key);
  std::size_t hash_val =
      std::hash<std::string>{}(target_ptr_stripped.ToString()) %
      this->_key_range_num;
#ifdef USE_TLKVCACHE
  IndexValueMap* temp = nullptr;
  if (this->_cache_n[hash_val]->get(target_ptr_stripped.ToString(), temp) != 0 ||
      temp == nullptr) {
    return FLATMAP_NOT_FOUND;
  }
  ParsedInternalKey parsed_key;
  if (!ParseInternalKey(temp->str_key, &parsed_key, false).ok()) {
    NOFDB_LOG_ERROR("ERROR: FlatMap cache: corrupt key in cache, for level str %s\n", temp->str_key.c_str());
    return FLATMAP_NOT_FOUND;
  }
  if (parsed_key.type == kTypeDeletion) {
    if (out != nullptr) {
      out->entry_status = EntryStatus::deleted;
      out->internal_key = temp->str_key;
    }
    return FLATMAP_DELETED;
  }
  if (temp->value_length == 0) {
    return FLATMAP_NOT_FOUND;
  }
  if (out != nullptr) {
    out->entry_status = EntryStatus::found;
    out->internal_key = temp->str_key;
    out->value_offset = temp->offset_value;
    out->value_length = temp->value_length;
    if (!temp->str_value.empty()) {
      out->has_cached_value = true;
      out->cached_value = temp->str_value;
    }
  }
  return FLATMAP_FIND_VALUE;
#else
  IndexValueMap temp;
  if (this->_cache_n[hash_val]->get(target_ptr_stripped.ToString(), temp) != 0) {
    return FLATMAP_NOT_FOUND;
  }
  ParsedInternalKey parsed_key;
  if (!ParseInternalKey(temp.str_key, &parsed_key, false).ok()) {
    NOFDB_LOG_ERROR("ERROR: FlatMap cache: corrupt key in cache, for level str %s\n", temp.str_key.c_str());
    return FLATMAP_NOT_FOUND;
  }
  if (parsed_key.type == kTypeDeletion) {
    if (out != nullptr) {
      out->entry_status = EntryStatus::deleted;
      out->internal_key = temp.str_key;
    }
    return FLATMAP_DELETED;
  }
  if (temp.value_length == 0) {
    return FLATMAP_NOT_FOUND;
  }
  if (out != nullptr) {
    out->entry_status = EntryStatus::found;
    out->internal_key = temp.str_key;
    out->value_offset = temp.offset_value;
    out->value_length = temp.value_length;
  }
  return FLATMAP_FIND_VALUE;
#endif
}

int NoFDBFlatMapCache::FindValue(const Slice& key, std::string* value) {
  Status status = Status::OK();
  Slice target_ptr_stripped = ExtractUserKey(key);
  std::size_t hash_val = std::hash<std::string>{}(target_ptr_stripped.ToString()) % this->_key_range_num;
#ifdef USE_TLKVCACHE
  IndexValueMap* temp;
  if (this->_cache_n[hash_val]->get(target_ptr_stripped.ToString(), temp) == 0) {
    if(temp->str_value.empty()){
      ParsedInternalKey parsed_key;
      if (!ParseInternalKey(temp->str_key, &parsed_key, false).ok()) {
        NOFDB_LOG_ERROR("ERROR: Global index cache: corrupt key in cache, for level str %s\n", temp->str_key.c_str());
        return FLATMAP_NOT_FOUND;
      } else if (parsed_key.type == kTypeDeletion) {
        value->clear();
        return FLATMAP_DELETED;
      } else {
        uint64_t length_to_read = (temp->offset_value % this->_lba_size) + temp->value_length;
        uint64_t lba_start = temp->offset_value / this->_lba_size;
        if (length_to_read == 0 || temp->value_length == 0) {
          return FLATMAP_NOT_FOUND;
        }
        void* dma_buffer = nullptr;
        uint32_t size = 0;
        if (length_to_read < FLATMAP_MIN_SPDK_READ_SIZE) {
          dma_buffer = spdk_dma_zmalloc(FLATMAP_MIN_SPDK_READ_SIZE, this->_lba_size, NULL);
          size = FLATMAP_MIN_SPDK_READ_SIZE;
        } else {
          size = (length_to_read + this->_lba_size - 1) / this->_lba_size * this->_lba_size;
          dma_buffer = spdk_dma_zmalloc(size, this->_lba_size, NULL);
        }
        if (nof_log_unlikely(dma_buffer == nullptr)) {
          NOFDB_LOG_ERROR("FindValue: dma_buffer alloc fail\n");
          return FLATMAP_NOT_FOUND;
        }
        uint64_t offset = lba_start * this->_lba_size;
        NoFIORequest batch_io;
        batch_io.buffer = dma_buffer;
        batch_io.offset = offset;
        batch_io.len = size;
        batch_io.source = NoFIOEngineSource::User;
        std::vector<NoFIORequest> batch_submit;
        batch_submit.push_back(batch_io);
        this->_nof_client->submit_local_read_batch(batch_submit);
        this->_nof_client->wait_local_batch();
        value->assign((char*)dma_buffer + (temp->offset_value % this->_lba_size), temp->value_length);
        temp->str_value.assign(value->data(), value->size());
        spdk_dma_free(dma_buffer);
        return FLATMAP_FIND_VALUE;
      }
    } else {
      ParsedInternalKey parsed_key;
      if (!ParseInternalKey(temp->str_key, &parsed_key, false).ok()) {
        NOFDB_LOG_ERROR("ERROR: Global index cache: corrupt key in cache, for level str %s\n", temp->str_key.c_str());
        return FLATMAP_NOT_FOUND;
      } else if (parsed_key.type == kTypeDeletion) {
        value->clear();
        return FLATMAP_DELETED;
      } else{
        value->assign(temp->str_value.data(), temp->str_value.size());
        if (value->empty()) {
          return FLATMAP_NOT_FOUND;
        } else {
          return FLATMAP_FIND_VALUE;
        }
      }
    }
  } else {
    return FLATMAP_NOT_FOUND;
  }
#else
  IndexValueMap temp;
  if (this->_cache_n[hash_val]->get(target_ptr_stripped.ToString(), temp) == 0) {
    ParsedInternalKey parsed_key;
    if (!ParseInternalKey(temp.str_key, &parsed_key, false).ok()) {
      NOFDB_LOG_ERROR("ERROR: Global index cache: corrupt key in cache, for level str %s\n", temp.str_key.c_str());
      return FLATMAP_NOT_FOUND;
    } else if (parsed_key.type == kTypeDeletion) {
      value->clear();
      return FLATMAP_DELETED;
    } else {
      uint64_t length_to_read = (temp.offset_value % this->_lba_size) + temp.value_length;
      uint64_t lba_start = temp.offset_value / this->_lba_size;
      if (length_to_read == 0 || temp.value_length == 0) {
        return FLATMAP_NOT_FOUND;
      }
      void* dma_buffer = nullptr;
      uint32_t size = 0;
      if (length_to_read < FLATMAP_MIN_SPDK_READ_SIZE) {
        dma_buffer = spdk_dma_zmalloc(FLATMAP_MIN_SPDK_READ_SIZE, this->_lba_size, NULL);
        size = FLATMAP_MIN_SPDK_READ_SIZE;
      } else {
        size = (length_to_read + this->_lba_size - 1) / this->_lba_size * this->_lba_size;
        dma_buffer = spdk_dma_zmalloc(size, this->_lba_size, NULL);
      }
      if (nof_log_unlikely(dma_buffer == nullptr)) {
        NOFDB_LOG_ERROR("FindValue: dma_buffer alloc fail\n");
        return FLATMAP_NOT_FOUND;
      }
      uint64_t offset = lba_start * this->_lba_size;
      NoFIORequest batch_io;
      batch_io.buffer = dma_buffer;
      batch_io.offset = offset;
      batch_io.len = size;
      batch_io.source = NoFIOEngineSource::User;
      std::vector<NoFIORequest> batch_submit;
      batch_submit.push_back(batch_io);
      this->_nof_client->submit_local_read_batch(batch_submit);
      this->_nof_client->wait_local_batch();
      value->assign((char*)dma_buffer + (temp.offset_value % this->_lba_size), temp.value_length);
      spdk_dma_free(dma_buffer);
      return FLATMAP_FIND_VALUE;
    }
  } else {
    return FLATMAP_NOT_FOUND;
  }
#endif
}

Status NoFDBFlatMapCache::InsertCache(SSTableIndexCompressed* iterator) {
  Status status = Status::OK();
  std::vector<std::pair<std::string, IndexValueMap>>* new_kvs = iterator->_index.items();
  uint64_t kv_num = new_kvs->size();
  for (uint64_t i = 0; i < kv_num; i++) {
    std::size_t hash_val = std::hash<std::string>{}((*new_kvs)[i].first) % this->_key_range_num;
#ifdef USE_TLKVCACHE
    IndexValueMap* temp;
    if (this->_cache_n[hash_val]->get((*new_kvs)[i].first, temp) == 0) {
      std::string now_internal_key = temp->str_key;
      std::string new_internal_key = (*new_kvs)[i].second.str_key;
      if (_comparator->Compare(now_internal_key, new_internal_key) < 0) {
        this->_cache_n[hash_val]->put((*new_kvs)[i].first, (*new_kvs)[i].second);
      }
    } else {
      this->_cache_n[hash_val]->put((*new_kvs)[i].first, (*new_kvs)[i].second);
    }
#else
    IndexValueMap temp;
    if (this->_cache_n[hash_val]->get((*new_kvs)[i].first, temp) == 0) {
      std::string now_internal_key = temp.str_key;
      std::string new_internal_key = (*new_kvs)[i].second.str_key;
      if (_comparator->Compare(now_internal_key, new_internal_key) < 0) {
        this->_cache_n[hash_val]->put((*new_kvs)[i].first, (*new_kvs)[i].second);
      }
    } else {
      this->_cache_n[hash_val]->put((*new_kvs)[i].first, (*new_kvs)[i].second);
    }
#endif
  }
  delete new_kvs;
  if (!NoFDBConfig::use_index_cache) {
    delete iterator;
  }
  return status;
}

template class LRUKVCache<std::string, IndexValueMap, KVCacheWithLock>;

}  // namespace ROCKSDB_NAMESPACE
