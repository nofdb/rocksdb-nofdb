#ifndef NOFDB_SSTABLE_H
#define NOFDB_SSTABLE_H

#include <atomic>

#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class EntryStatus { found, deleted, notfound };

class NoFDBSSTable {
 public:
  NoFDBSSTable(const node_id_t& whoami,
               const NOF_LOG_NAMESPACE::DeviceInfo& info,
               NoFDBSSTableAllocator* sstable_allocator);
  virtual ~NoFDBSSTable();

  virtual Status DeleteSSTable(const uint8_t& level,
                               const SSMetaData& meta);
  virtual NoFDBDiagnostics GetDiagnostics() const = 0;

  uint64_t GetFlushWriteBytes() {
    return _flush_write_bytes.load(std::memory_order_relaxed);
  }

  uint64_t GetCompactionWriteBytes() {
    return _compaction_write_bytes.load(std::memory_order_relaxed);
  }

  uint64_t GetLbaSize() const { return lba_size_; }
  uint64_t GetMaxTransferSize() const { return max_xfer_size_; }

 protected:
  NoFDBSSTableAllocator* sstable_allocator_;
  uint64_t lba_size_;
  uint64_t max_xfer_size_;
  std::atomic<uint64_t> _flush_write_bytes;
  std::atomic<uint64_t> _compaction_write_bytes;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_H
