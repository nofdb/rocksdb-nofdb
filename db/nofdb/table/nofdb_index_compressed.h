#ifndef NOFDB_INDEX_COMPRESSED_H
#define NOFDB_INDEX_COMPRESSED_H

#include "db/dbformat.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/table/nofdb_sstable_reader.h"
#include <iostream>
#include <optional>
#include <vector>
#include <unordered_map>

//#define BATCH_SUBMIT

namespace ROCKSDB_NAMESPACE {

#define FIND_VALUE 1
#define NOT_FOUND 0
#define DELETED -1

#define MIN_SPDK_READ_SIZE 4096

struct IndexValueMap{
  std::string str_key;
  uint64_t offset_value;
  uint32_t value_length;
#ifdef USE_TLKVCACHE
  std::string str_value;
#endif
};

template <typename KeyType, typename ValueType>
class KeyToOffsetMap {
public:
  void insert(const KeyType& key, const ValueType& value){
    map_[key] = value;
  }

  std::optional<ValueType> seek(const KeyType& key) const{
    auto it = map_.find(key);
    if (it != map_.end()){
        return it->second;
    }
    return std::nullopt;
  }

  bool remove(const KeyType& key){
    return map_.erase(key) > 0;
  }

  size_t size() const{
    return map_.size();
  }

  void clear(){
    map_.clear();
  }

  void reserve(size_t capacity){
    map_.reserve(capacity);
  }

  bool contains(const std::string& key) const{
    return map_.find(key) != map_.end();
  }

  std::vector<KeyType> keys() const {
    std::vector<KeyType> result;
    result.reserve(map_.size());
    for (const auto& [key, _] : map_) {
      result.emplace_back(key);
    }
    return result;
  }

  std::vector<ValueType> values() const {
    std::vector<ValueType> result;
    result.reserve(map_.size());
    for (const auto& [_, value] : map_) {
      result.emplace_back(value);
    }
    return result;
  }

  std::vector<std::pair<KeyType, ValueType>>* items() const {
    std::vector<std::pair<KeyType, ValueType>>* result = new std::vector<std::pair<KeyType, ValueType>>();
    result->reserve(map_.size());
    
    for (const auto& [key, value] : map_) {
      result->emplace_back(key, value);
    }
    
    return result;
  }

private:
  std::unordered_map<KeyType, ValueType> map_;
};

class SSTableIndexCompressed : public Iterator {
 public:
  SSTableIndexCompressed(const Comparator* comparator, char* data,
                            uint64_t data_size, uint64_t num_restarts, uint64_t addr_start, uint64_t lba_size, bool delete_data = true);
  ~SSTableIndexCompressed();
  void Next() override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void SeekForPrev(const Slice& target) override;
  void Prev() override;
  void Seek(const Slice& target) override;
  int LookupValueLocation(const Slice& key, IndexValueMap* out) const;
  int FindValue(const Slice& key, std::string* value, NoFClient* nof_client) const;

  bool Valid() const override {
    return _status.ok() && _current < _data_size && _current >= _kv_pairs_offset &&
          _restart_index <= _num_restarts;
  }
  Status status() const override { return _status; }
  bool ok() const { return _status.ok(); }
  Slice key() const override {
    assert(Valid());
    return _key;
  }
  Slice value() const override {
    assert(Valid());
    return _value;
  }

  KeyToOffsetMap<std::string, IndexValueMap> _index;
 private:
  void CorruptionError();
  bool ParseNextKey();
  inline int Compare(const Slice& a, const Slice& b) const {
    return _comparator->Compare(a, b);
  }
  inline uint64_t NextEntryOffset() const {
    return (_value.data() + _value.size()) - _data;
  }
  uint64_t GetRestartPoint(uint64_t index);
  void SeekToRestartPoint(uint64_t index);

  const Comparator* const _comparator;
  char* _data;
  uint64_t const _num_restarts;
  const uint64_t _kv_pairs_offset;

  uint64_t _current;
  uint64_t _restart_index;
  uint64_t _data_size;
  std::string _key;
  Slice _value;
  Status _status;
  uint64_t _addr_start;
  uint64_t _lba_size;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_INDEX_COMPRESSED_H
