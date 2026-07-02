#ifndef NOFDB_INDEX_COMPRESSED_H
#define NOFDB_INDEX_COMPRESSED_H

#include "db/dbformat.h"
#include "db/nofdb/table/nofdb_point_index_map.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include <functional>
#include <limits>
#include <string>

//#define BATCH_SUBMIT

namespace ROCKSDB_NAMESPACE {

#define FIND_VALUE 1
#define NOT_FOUND 0
#define DELETED -1

struct IndexValueMap{
  std::string str_key;
  uint64_t offset_value;
  uint32_t value_length;
  uint64_t source_ss_number = std::numeric_limits<uint64_t>::max();
  uint8_t source_level = std::numeric_limits<uint8_t>::max();
};

class SSTableIndexCompressed : public Iterator {
 public:
  SSTableIndexCompressed(const Comparator* comparator,
                         NoFDBSSTableView view, uint64_t addr_start,
                         uint64_t lba_size,
                         const std::function<bool()>& should_yield =
                             std::function<bool()>());
  ~SSTableIndexCompressed();
  void Next() override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void SeekForPrev(const Slice& target) override;
  void Prev() override;
  void Seek(const Slice& target) override;
  int LookupValueLocation(const Slice& key, IndexValueMap* out) const;
  size_t EntryCount() const { return _index.Size(); }

  bool Valid() const override {
    return _status.ok() && _current < _data_size &&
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

  NoFDBPointIndexMap<std::string, IndexValueMap> _index;
 private:
  void CorruptionError();
  bool ParseNextKey();
  void InsertIndexValue(const std::string& user_key,
                        const IndexValueMap& value);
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
  char* _owned_data;
  uint64_t const _num_restarts;
  char* _restart_array_data;
  NoFDBSSTableBufferOwner _owner;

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
