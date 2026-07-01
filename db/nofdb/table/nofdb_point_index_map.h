#ifndef NOFDB_POINT_INDEX_MAP_H
#define NOFDB_POINT_INDEX_MAP_H

#include <cstddef>

#include <butil/containers/flat_map.h>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

template <typename KeyType, typename ValueType>
class NoFDBPointIndexMap {
 public:
  NoFDBPointIndexMap() = default;
  NoFDBPointIndexMap(const NoFDBPointIndexMap&) = delete;
  NoFDBPointIndexMap& operator=(const NoFDBPointIndexMap&) = delete;

  void Init(size_t expected_entries) {
    const size_t bucket_count = expected_entries + expected_entries / 4 + 1;
    if (!map_.initialized()) {
      map_.init(bucket_count == 0 ? 1 : bucket_count);
      return;
    }
    if (bucket_count > map_.bucket_count()) {
      map_.resize(bucket_count);
    }
  }

  bool InsertIfAbsent(const KeyType& key, const ValueType& value) {
    EnsureInitializedForSize(Size() + 1);
    if (map_.seek(key) != nullptr) {
      return false;
    }
    return map_.insert(key, value) != nullptr;
  }

  void InsertOrAssign(const KeyType& key, const ValueType& value) {
    EnsureInitializedForSize(Size() + 1);
    map_.insert(key, value);
  }

  const ValueType* Find(const KeyType& key) const {
    if (!map_.initialized()) {
      return nullptr;
    }
    return map_.seek(key);
  }

  ValueType* Find(const KeyType& key) {
    if (!map_.initialized()) {
      return nullptr;
    }
    return map_.seek(key);
  }

  bool Remove(const KeyType& key) {
    if (!map_.initialized()) {
      return false;
    }
    return map_.erase(key) > 0;
  }

  size_t Size() const {
    return map_.initialized() ? map_.size() : 0;
  }

  void Clear() {
    if (map_.initialized()) {
      map_.clear();
    }
  }

  template <typename Fn>
  void ForEach(Fn&& fn) const {
    if (!map_.initialized()) {
      return;
    }
    for (typename butil::FlatMap<KeyType, ValueType>::const_iterator it =
             map_.begin();
         it != map_.end(); ++it) {
      fn(it->first, it->second);
    }
  }

 private:
  void EnsureInitializedForSize(size_t expected_entries) {
    if (!map_.initialized()) {
      Init(expected_entries);
    }
  }

  butil::FlatMap<KeyType, ValueType> map_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_POINT_INDEX_MAP_H
