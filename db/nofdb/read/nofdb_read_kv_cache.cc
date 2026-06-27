#include "db/nofdb/read/nofdb_read_kv_cache.h"

#include <utility>

namespace ROCKSDB_NAMESPACE {

size_t ReadKVCache::ComputeReadPartitionCapacity(
    size_t capacity_entries, uint64_t read_partition_ratio,
    uint64_t recent_write_partition_ratio) {
  if (capacity_entries == 0) {
    return 0;
  }
  const uint64_t ratio_sum =
      read_partition_ratio + recent_write_partition_ratio;
  if (ratio_sum == 0 || read_partition_ratio == 0) {
    return recent_write_partition_ratio == 0 ? capacity_entries : 0;
  }
  if (recent_write_partition_ratio == 0) {
    return capacity_entries;
  }

  size_t read_capacity = static_cast<size_t>(
      (static_cast<uint64_t>(capacity_entries) * read_partition_ratio) /
      ratio_sum);
  size_t recent_write_capacity = capacity_entries - read_capacity;

  if (read_capacity == 0) {
    read_capacity = 1;
    recent_write_capacity = capacity_entries - read_capacity;
  }
  if (capacity_entries > 1 && recent_write_capacity == 0) {
    recent_write_capacity = 1;
    read_capacity = capacity_entries - recent_write_capacity;
  }
  return read_capacity;
}

ReadKVCache::ReadKVCache(size_t capacity_entries,
                         uint64_t read_partition_ratio,
                         uint64_t recent_write_partition_ratio)
    : capacity_entries_(capacity_entries),
      read_capacity_entries_(ComputeReadPartitionCapacity(
          capacity_entries, read_partition_ratio,
          recent_write_partition_ratio)),
      recent_write_capacity_entries_(capacity_entries -
                                     read_capacity_entries_),
      read_head_(std::string(), std::string(), 0, Partition::kRead),
      read_tail_(std::string(), std::string(), 0, Partition::kRead),
      recent_write_head_(std::string(), std::string(), 0,
                         Partition::kRecentWrite),
      recent_write_tail_(std::string(), std::string(), 0,
                         Partition::kRecentWrite) {
  read_head_.next = &read_tail_;
  read_tail_.prev = &read_head_;
  recent_write_head_.next = &recent_write_tail_;
  recent_write_tail_.prev = &recent_write_head_;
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
  *value = node->value;
  if (node->partition == Partition::kRecentWrite) {
    recent_write_hit_.fetch_add(1, std::memory_order_relaxed);
    MoveToPartitionHead(node, Partition::kRead);
    recent_write_promote_.fetch_add(1, std::memory_order_relaxed);
  } else {
    MoveToHead(node);
  }
  hit_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void ReadKVCache::InsertFromRead(const Slice& key, const Slice& value,
                                 uint64_t sequence) {
  InsertFromRead(key.ToString(), value, sequence);
}

void ReadKVCache::InsertFromRead(const std::string& key, const Slice& value,
                                 uint64_t sequence) {
  if (capacity_entries_ == 0 || read_capacity_entries_ == 0) {
    return;
  }
  auto it = table_.find(key);
  if (it != table_.end()) {
    Node* node = it->second;
    if (sequence >= node->sequence) {
      node->value.assign(value.data(), value.size());
      node->sequence = sequence;
      MoveToPartitionHead(node, Partition::kRead);
    }
    return;
  }

  Node* node = new Node(key, value.ToString(), sequence, Partition::kRead);
  table_[node->key] = node;
  AddToHead(node, Partition::kRead);
  entries_.fetch_add(1, std::memory_order_relaxed);
  read_partition_entries_.fetch_add(1, std::memory_order_relaxed);
  read_insert_.fetch_add(1, std::memory_order_relaxed);
  EvictTailIfNeeded(Partition::kRead);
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
    MoveToHead(node);
  } else {
    put_stale_ignored_.fetch_add(1, std::memory_order_relaxed);
  }
  put_update_hit_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool ReadKVCache::InsertOrUpdateFromPut(const Slice& key, const Slice& value,
                                        uint64_t sequence) {
  return InsertOrUpdateFromPut(key.ToString(), value, sequence);
}

bool ReadKVCache::InsertOrUpdateFromPut(const std::string& key,
                                        const Slice& value,
                                        uint64_t sequence) {
  if (capacity_entries_ == 0) {
    put_update_miss_noop_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  auto it = table_.find(key);
  if (it != table_.end()) {
    Node* node = it->second;
    if (sequence >= node->sequence) {
      node->value.assign(value.data(), value.size());
      node->sequence = sequence;
      if (recent_write_capacity_entries_ > 0) {
        MoveToPartitionHead(node, Partition::kRecentWrite);
      } else {
        MoveToHead(node);
      }
    } else {
      put_stale_ignored_.fetch_add(1, std::memory_order_relaxed);
    }
    put_update_hit_.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  if (recent_write_capacity_entries_ == 0) {
    put_update_miss_noop_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  Node* node =
      new Node(key, value.ToString(), sequence, Partition::kRecentWrite);
  table_[node->key] = node;
  AddToHead(node, Partition::kRecentWrite);
  entries_.fetch_add(1, std::memory_order_relaxed);
  recent_write_partition_entries_.fetch_add(1, std::memory_order_relaxed);
  recent_write_insert_.fetch_add(1, std::memory_order_relaxed);
  EvictTailIfNeeded(Partition::kRecentWrite);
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
  Node* node = read_head_.next;
  while (node != nullptr && node != &read_tail_) {
    Node* next = node->next;
    delete node;
    node = next;
  }
  node = recent_write_head_.next;
  while (node != nullptr && node != &recent_write_tail_) {
    Node* next = node->next;
    delete node;
    node = next;
  }
  table_.clear();
  read_head_.next = &read_tail_;
  read_tail_.prev = &read_head_;
  recent_write_head_.next = &recent_write_tail_;
  recent_write_tail_.prev = &recent_write_head_;
  entries_.store(0, std::memory_order_relaxed);
  read_partition_entries_.store(0, std::memory_order_relaxed);
  recent_write_partition_entries_.store(0, std::memory_order_relaxed);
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
  stats.recent_write_insert =
      recent_write_insert_.load(std::memory_order_relaxed);
  stats.recent_write_hit =
      recent_write_hit_.load(std::memory_order_relaxed);
  stats.recent_write_promote =
      recent_write_promote_.load(std::memory_order_relaxed);
  stats.put_stale_ignored =
      put_stale_ignored_.load(std::memory_order_relaxed);
  stats.invalidate = invalidate_.load(std::memory_order_relaxed);
  stats.evict = evict_.load(std::memory_order_relaxed);
  stats.read_partition_evict =
      read_partition_evict_.load(std::memory_order_relaxed);
  stats.recent_write_partition_evict =
      recent_write_partition_evict_.load(std::memory_order_relaxed);
  stats.entries = entries_.load(std::memory_order_relaxed);
  stats.read_partition_entries =
      read_partition_entries_.load(std::memory_order_relaxed);
  stats.recent_write_partition_entries =
      recent_write_partition_entries_.load(std::memory_order_relaxed);
  return stats;
}

ReadKVCache::Node* ReadKVCache::Head(Partition partition) {
  return partition == Partition::kRead ? &read_head_ : &recent_write_head_;
}

ReadKVCache::Node* ReadKVCache::Tail(Partition partition) {
  return partition == Partition::kRead ? &read_tail_ : &recent_write_tail_;
}

const ReadKVCache::Node* ReadKVCache::Head(Partition partition) const {
  return partition == Partition::kRead ? &read_head_ : &recent_write_head_;
}

const ReadKVCache::Node* ReadKVCache::Tail(Partition partition) const {
  return partition == Partition::kRead ? &read_tail_ : &recent_write_tail_;
}

std::atomic<uint64_t>& ReadKVCache::EntryCounter(Partition partition) {
  return partition == Partition::kRead ? read_partition_entries_
                                       : recent_write_partition_entries_;
}

const std::atomic<uint64_t>& ReadKVCache::EntryCounter(
    Partition partition) const {
  return partition == Partition::kRead ? read_partition_entries_
                                       : recent_write_partition_entries_;
}

void ReadKVCache::AddToHead(Node* node, Partition partition) {
  node->partition = partition;
  Node* head = Head(partition);
  node->prev = head;
  node->next = head->next;
  head->next->prev = node;
  head->next = node;
}

void ReadKVCache::RemoveFromList(Node* node) {
  node->prev->next = node->next;
  node->next->prev = node->prev;
  node->prev = nullptr;
  node->next = nullptr;
}

void ReadKVCache::MoveToHead(Node* node) {
  if (node->prev == Head(node->partition)) {
    return;
  }
  const Partition partition = node->partition;
  RemoveFromList(node);
  AddToHead(node, partition);
}

void ReadKVCache::MoveToPartitionHead(Node* node, Partition partition) {
  if (node->partition == partition) {
    MoveToHead(node);
    return;
  }
  if (partition == Partition::kRead && read_capacity_entries_ == 0) {
    DeleteNode(node);
    return;
  }
  if (partition == Partition::kRecentWrite &&
      recent_write_capacity_entries_ == 0) {
    DeleteNode(node);
    return;
  }

  const Partition old_partition = node->partition;
  RemoveFromList(node);
  EntryCounter(old_partition).fetch_sub(1, std::memory_order_relaxed);
  AddToHead(node, partition);
  EntryCounter(partition).fetch_add(1, std::memory_order_relaxed);
  EvictTailIfNeeded(partition);
}

void ReadKVCache::EvictTailIfNeeded(Partition partition) {
  const size_t capacity = partition == Partition::kRead
                              ? read_capacity_entries_
                              : recent_write_capacity_entries_;
  while (EntryCounter(partition).load(std::memory_order_relaxed) > capacity) {
    Node* victim = Tail(partition)->prev;
    if (victim == Head(partition)) {
      return;
    }
    DeleteNode(victim);
    evict_.fetch_add(1, std::memory_order_relaxed);
    if (partition == Partition::kRead) {
      read_partition_evict_.fetch_add(1, std::memory_order_relaxed);
    } else {
      recent_write_partition_evict_.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

void ReadKVCache::DeleteNode(Node* node) {
  table_.erase(node->key);
  const Partition partition = node->partition;
  RemoveFromList(node);
  delete node;
  entries_.fetch_sub(1, std::memory_order_relaxed);
  EntryCounter(partition).fetch_sub(1, std::memory_order_relaxed);
}

}  // namespace ROCKSDB_NAMESPACE
