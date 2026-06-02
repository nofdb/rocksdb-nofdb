#ifndef USER_COMPARATOR_WRAPPER_H
#define USER_COMPARATOR_WRAPPER_H

#include <vector>
#include "rocksdb/slice.h"
#include "rocksdb/comparator.h"
#include "rocksdb/iterator.h"
#include "table/internal_iterator.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/nofdb/memtable/nofdb_memtable.h"

namespace ROCKSDB_NAMESPACE{

class MemComparatorWrapper : public rocksdb::Iterator {
public:
    MemComparatorWrapper(InternalIterator* iter, NoFDBMemtable* memtable, const Comparator* user_comparator);
    
    ~MemComparatorWrapper();

    bool Valid() const override;
    void SeekToFirst() override;
    void SeekToLast() override;
    void Seek(const rocksdb::Slice& target) override;
    void Next() override;
    void Prev() override;
    rocksdb::Slice key() const override;
    rocksdb::Slice value() const override;
    rocksdb::Status status() const override;
    void SeekForPrev(const Slice& target) override;

private:
    const rocksdb::Comparator* _user_comparator;
    InternalIterator* _iter;
    NoFDBMemtable* _memtable;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // USER_COMPARATOR_WRAPPER_H