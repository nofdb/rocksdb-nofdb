#ifndef NOFDB_METADATA_H
#define NOFDB_METADATA_H

#include "db/dbformat.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
// boost lockfree header
#include <boost/lockfree/queue.hpp>
#include <atomic>
#include <memory>
#include <mutex>

namespace ROCKSDB_NAMESPACE {

struct SSMetaData 
{
  SSMetaData()
      : refs(0), 
        allowed_seeks(1 << 30), 
        version_no(0), 
        level(0),
        kv_count(0),
        runtime_index_mutex(std::make_shared<std::mutex>())
  {
    L0.parallel_no = 0;
    L0.version_no = 0;
    LBAInfo.lba_start_ = 0;
    LBAInfo.lba_end_ = 0;
    LBAInfo.lba_count_ = 0;
    LBAInfo.lba_offset_ = 0;
  }
  
  // copy function
  static SSMetaData copy(const SSMetaData& m) 
  {
    SSMetaData mnew;
    
    mnew.refs = m.refs;
    mnew.allowed_seeks = m.allowed_seeks;
    mnew.version_no = m.version_no;

    mnew.L0 = {.parallel_no = m.L0.parallel_no};

    // no need to copy LBAInfo and level
    // mnew.LBAInfo = {
    //           .lba_start_ = m.LBAInfo.lba_start_,
    //           .lba_end_ = m.LBAInfo.lba_end_,
    //           .lba_count_ = m.LBAInfo.lba_count_,
    //           .lba_offset_ = m.LBAInfo.lba_offset_
    // };
    // mnew.level = m.level;
    mnew.kv_count = m.kv_count;
    mnew.smallest = m.smallest;
    mnew.largest = m.largest;
    mnew.runtime_index = std::atomic_load_explicit(
        &m.runtime_index, std::memory_order_acquire);
    mnew.runtime_index_mutex = m.runtime_index_mutex;
    
    return mnew;
  }

  static SSMetaData copy_simple(const SSMetaData& m) 
  {
    SSMetaData mnew;
    
    mnew.refs = m.refs;
    mnew.allowed_seeks = m.allowed_seeks;
    mnew.version_no = m.version_no;

    mnew.L0 = {.parallel_no = m.L0.parallel_no};

    mnew.LBAInfo = {
              .lba_start_ = m.LBAInfo.lba_start_,
              .lba_end_ = m.LBAInfo.lba_end_,
              .lba_count_ = m.LBAInfo.lba_count_,
              .lba_offset_ = m.LBAInfo.lba_offset_
    };
    mnew.level = m.level;
    mnew.kv_count = m.kv_count;
    mnew.smallest = m.smallest;
    mnew.largest = m.largest;
    mnew.runtime_index = std::atomic_load_explicit(
        &m.runtime_index, std::memory_order_acquire);
    mnew.runtime_index_mutex = m.runtime_index_mutex;
    
    return mnew;
  }

  // set LBAInfo funtion
  static void SetLBAInfo(SSMetaData *m, const uint64_t &lba_start, const uint64_t &lba_end)
  {
    m->LBAInfo.lba_start_ = lba_start;
    m->LBAInfo.lba_end_ = lba_end;
    m->LBAInfo.lba_count_ = lba_end - lba_start;
  }

  static void SetLBAOffset(SSMetaData *m, const uint64_t &lba_offset)
  {
    assert(lba_offset <= m->LBAInfo.lba_count_);
    m->LBAInfo.lba_offset_ = lba_offset;
  }

  int refs;
  int allowed_seeks;            // seeks allowed until compaction
  uint64_t version_no;          // version identifier (instead of: number)
  // uint64_t sstable_id;          // sstable file identifer id. reserved
  
  /** 为了与上层同步接口 */
  struct
  {
    uint8_t parallel_no{0};      // parallel number of L0
    uint64_t version_no;        // Used for versioning with multiple L0 threads.
  } L0;

  struct 
  {
    uint64_t lba_start_;
    uint64_t lba_end_;
    // data size in blocks = lba_end_ - lba_start_
    uint64_t lba_count_;
    // 当前相对于 lba_start_ 的偏移量，记录占用大小，单位为 Block
    uint64_t lba_offset_;
  } LBAInfo;
  
  uint8_t level;                // level of sstable
  uint64_t kv_count;            // number of kv pairs (instead of: numbers)
  InternalKey smallest;         // smallest internal key served by table
  InternalKey largest;          // largest internal key served by table
  std::shared_ptr<SSTableIndexCompressed> runtime_index;
  std::shared_ptr<std::mutex> runtime_index_mutex;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_METADATA_H
