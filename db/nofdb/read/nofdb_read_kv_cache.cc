#include "db/nofdb/read/nofdb_read_kv_cache.h"

#include <utility>

namespace ROCKSDB_NAMESPACE {

ReadKVCache::ReadKVCache(size_t capacity_entries)
    : capacity_entries_(capacity_entries), head_(std::string(), std::string(), 0),
      tail_(std::string(), std::string(), 0) {
  head_.next = &tail_;
  tail_.prev = &head_;
  if (capacity_entries_ > 0) {
    table_.reserve(capacity_entries_);
  }
}

ReadKVCache::~ReadKVCache() { Clear(); }

bool ReadKVCache::Get(const Slice& key, std::string* value) {
  return Get(key.ToString(), value);
}

bool ReadKVCache::Get(const std::string& key, std::string* value) {
  lookup_.fetch_add(1, std::memory_order_relaxed);
  if (capacity_entries_ == 0 || value == nullptr) {
    miss_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  auto it = table_.find(key);
  if (it == table_.end()) {
    miss_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  Node* node = it->second;
  MoveToHead(node);
  *value = node->value;
  hit_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void ReadKVCache::InsertFromRead(const Slice& key, const Slice& value,
                                 uint64_t sequence) {
  InsertFromRead(key.ToString(), value, sequence);
}

void ReadKVCache::InsertFromRead(const std::string& key, const Slice& value,
                                 uint64_t sequence) {
  if (capacity_entries_ == 0) {
    return;
  }
  auto it = table_.find(key);
  if (it != table_.end()) {
    Node* node = it->second;
    if (sequence >= node->sequence) {
      node->value.assign(value.data(), value.size());
      node->sequence = sequence;
    }
    MoveToHead(node);
    return;
  }

  Node* node = new Node(key, value.ToString(), sequence);
  table_[node->key] = node;
  AddToHead(node);
  entries_.fetch_add(1, std::memory_order_relaxed);
  read_insert_.fetch_add(1, std::memory_order_relaxed);
  EvictTailIfNeeded();
}

bool ReadKVCache::UpdateIfPresentFromPut(const Slice& key, const Slice& value,
                                         uint64_t sequence) {
  return UpdateIfPresentFromPut(key.ToString(), value, sequence);
}

bool ReadKVCache::UpdateIfPresentFromPut(const std::string& key,
                                         const Slice& value,
                                         uint64_t sequence) {
  if (capacity_entries_ == 0) {
    put_update_miss_noop_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  auto it = table_.find(key);
  if (it == table_.end()) {
    put_update_miss_noop_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  Node* node = it->second;
  if (sequence >= node->sequence) {
    node->value.assign(value.data(), value.size());
    node->sequence = sequence;
  }
  put_update_hit_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool ReadKVCache::Erase(const Slice& key) {
  return Erase(key.ToString());
}

bool ReadKVCache::Erase(const std::string& key) {
  if (capacity_entries_ == 0) {
    return false;
  }
  auto it = table_.find(key);
  if (it == table_.end()) {
    return false;
  }
  DeleteNode(it->second);
  invalidate_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void ReadKVCache::Clear() {
  Node* node = head_.next;
  while (node != nullptr && node != &tail_) {
    Node* next = node->next;
    delete node;
    node = next;
  }
  table_.clear();
  head_.next = &tail_;
  tail_.prev = &head_;
  entries_.store(0, std::memory_order_relaxed);
}

ReadKVCacheStats ReadKVCache::SnapshotStats() const {
  ReadKVCacheStats stats;
  stats.lookup = lookup_.load(std::memory_order_relaxed);
  stats.hit = hit_.load(std::memory_order_relaxed);
  stats.miss = miss_.load(std::memory_order_relaxed);
  stats.read_insert = read_insert_.load(std::memory_order_relaxed);
  stats.put_update_hit = put_update_hit_.load(std::memory_order_relaxed);
  stats.put_update_miss_noop =
      put_update_miss_noop_.load(std::memory_order_relaxed);
  stats.invalidate = invalidate_.load(std::memory_order_relaxed);
  stats.evict = evict_.load(std::memory_order_relaxed);
  stats.entries = entries_.load(std::memory_order_relaxed);
  return stats;
}

void ReadKVCache::AddToHead(Node* node) {
  node->prev = &head_;
  node->next = head_.next;
  head_.next->prev = node;
  head_.next = node;
}

void ReadKVCache::RemoveFromList(Node* node) {
  node->prev->next = node->next;
  node->next->prev = node->prev;
  node->prev = nullptr;
  node->next = nullptr;
}

void ReadKVCache::MoveToHead(Node* node) {
  if (node->prev == &head_) {
    return;
  }
  RemoveFromList(node);
  AddToHead(node);
}

void ReadKVCache::EvictTailIfNeeded() {
  while (entries_.load(std::memory_order_relaxed) > capacity_entries_) {
    Node* victim = tail_.prev;
    if (victim == &head_) {
      return;
    }
    DeleteNode(victim);
    evict_.fetch_add(1, std::memory_order_relaxed);
  }
}

void ReadKVCache::DeleteNode(Node* node) {
  table_.erase(node->key);
  RemoveFromList(node);
  delete node;
  entries_.fetch_sub(1, std::memory_order_relaxed);
}

}  // namespace ROCKSDB_NAMESPACE
