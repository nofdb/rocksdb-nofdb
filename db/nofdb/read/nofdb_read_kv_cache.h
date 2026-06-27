#ifndef NOFDB_READ_KV_CACHE_H
#define NOFDB_READ_KV_CACHE_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

struct ReadKVCacheStats {
  uint64_t lookup = 0;
  uint64_t hit = 0;
  uint64_t miss = 0;
  uint64_t read_insert = 0;
  uint64_t put_update_hit = 0;
  uint64_t put_update_miss_noop = 0;
  uint64_t recent_write_insert = 0;
  uint64_t recent_write_hit = 0;
  uint64_t recent_write_promote = 0;
  uint64_t put_stale_ignored = 0;
  uint64_t invalidate = 0;
  uint64_t evict = 0;
  uint64_t read_partition_evict = 0;
  uint64_t recent_write_partition_evict = 0;
  uint64_t entries = 0;
  uint64_t read_partition_entries = 0;
  uint64_t recent_write_partition_entries = 0;
};

class ReadKVCache {
 public:
  explicit ReadKVCache(size_t capacity_entries,
                       uint64_t read_partition_ratio = 8,
                       uint64_t recent_write_partition_ratio = 2);
  ~ReadKVCache();

  ReadKVCache(const ReadKVCache&) = delete;
  ReadKVCache& operator=(const ReadKVCache&) = delete;

  bool Get(const Slice& key, std::string* value);
  bool Get(const std::string& key, std::string* value);
  void InsertFromRead(const Slice& key, const Slice& value,
                      uint64_t sequence);
  void InsertFromRead(const std::string& key, const Slice& value,
                      uint64_t sequence);
  bool UpdateIfPresentFromPut(const Slice& key, const Slice& value,
                              uint64_t sequence);
  bool UpdateIfPresentFromPut(const std::string& key, const Slice& value,
                              uint64_t sequence);
  bool InsertOrUpdateFromPut(const Slice& key, const Slice& value,
                             uint64_t sequence);
  bool InsertOrUpdateFromPut(const std::string& key, const Slice& value,
                             uint64_t sequence);
  bool Erase(const Slice& key);
  bool Erase(const std::string& key);
  void Clear();

  size_t Size() const { return entries_.load(std::memory_order_relaxed); }
  size_t Capacity() const { return capacity_entries_; }
  size_t ReadPartitionCapacity() const { return read_capacity_entries_; }
  size_t RecentWritePartitionCapacity() const {
    return recent_write_capacity_entries_;
  }
  ReadKVCacheStats SnapshotStats() const;

 private:
  enum class Partition : uint8_t {
    kRead = 0,
    kRecentWrite = 1,
  };

  struct Node {
    Node(std::string k, std::string v, uint64_t seq, Partition p)
        : key(std::move(k)),
          value(std::move(v)),
          sequence(seq),
          partition(p) {}

    std::string key;
    std::string value;
    uint64_t sequence = 0;
    Partition partition = Partition::kRead;
    Node* prev = nullptr;
    Node* next = nullptr;
  };

  static size_t ComputeReadPartitionCapacity(
      size_t capacity_entries, uint64_t read_partition_ratio,
      uint64_t recent_write_partition_ratio);

  Node* Head(Partition partition);
  Node* Tail(Partition partition);
  const Node* Head(Partition partition) const;
  const Node* Tail(Partition partition) const;
  std::atomic<uint64_t>& EntryCounter(Partition partition);
  const std::atomic<uint64_t>& EntryCounter(Partition partition) const;

  void AddToHead(Node* node, Partition partition);
  void RemoveFromList(Node* node);
  void MoveToHead(Node* node);
  void MoveToPartitionHead(Node* node, Partition partition);
  void EvictTailIfNeeded(Partition partition);
  void DeleteNode(Node* node);

  const size_t capacity_entries_;
  const size_t read_capacity_entries_;
  const size_t recent_write_capacity_entries_;
  std::unordered_map<std::string, Node*> table_;
  Node read_head_;
  Node read_tail_;
  Node recent_write_head_;
  Node recent_write_tail_;
  std::atomic<uint64_t> lookup_{0};
  std::atomic<uint64_t> hit_{0};
  std::atomic<uint64_t> miss_{0};
  std::atomic<uint64_t> read_insert_{0};
  std::atomic<uint64_t> put_update_hit_{0};
  std::atomic<uint64_t> put_update_miss_noop_{0};
  std::atomic<uint64_t> recent_write_insert_{0};
  std::atomic<uint64_t> recent_write_hit_{0};
  std::atomic<uint64_t> recent_write_promote_{0};
  std::atomic<uint64_t> put_stale_ignored_{0};
  std::atomic<uint64_t> invalidate_{0};
  std::atomic<uint64_t> evict_{0};
  std::atomic<uint64_t> read_partition_evict_{0};
  std::atomic<uint64_t> recent_write_partition_evict_{0};
  std::atomic<uint64_t> entries_{0};
  std::atomic<uint64_t> read_partition_entries_{0};
  std::atomic<uint64_t> recent_write_partition_entries_{0};
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_READ_KV_CACHE_H
