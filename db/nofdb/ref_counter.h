#ifndef NOFDB_REF_COUNTER_H
#define NOFDB_REF_COUNTER_H

#include <cassert>
#include <memory>
#include "rocksdb/rocksdb_namespace.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"

namespace ROCKSDB_NAMESPACE {
    
class RefCounter {
public:
  RefCounter() : _refs(0), _is_deleted(false){}
  virtual ~RefCounter() = default;

  void Ref() {
    _refs.fetch_add(1, std::memory_order_seq_cst);
  }

  void Unref() {
    if(!_is_deleted && _refs.fetch_sub(1, std::memory_order_seq_cst) == 1){
      _is_deleted = true;
      delete this;
    }
  }

  size_t Getref() const {
    return _refs.load(std::memory_order_seq_cst);
  }

private:
  std::atomic<size_t> _refs;
  bool _is_deleted;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_REF_COUNTER_H