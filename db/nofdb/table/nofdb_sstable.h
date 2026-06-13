#ifndef NOFDB_SSTABLE_H
#define NOFDB_SSTABLE_H

#include "db/nofdb/utils/nofdb_diagnostics.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
// #include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

#include <map>
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/space/nof_log_common.h"

/**
 * 作用类似于接口，
 * 包含一个私有 Allocator 和 NoFClient，
 * Allocator 用于分配新的空闲块地址以及回收，由 Manager 传入；
 * NoFClient 用于读写落盘；
 * 只有当真正需要 Write 的时候才分配地址。
 */

namespace ROCKSDB_NAMESPACE {

enum class EntryStatus { found, deleted, notfound };

/** async read context */
struct AsyncReadCtx
{
  // read buffer
  char *data_;
  // spdk buffer
  void *spdk_buffer_;
  // data/buffer size in unit of bytes
  size_t size_in_bytes_;
  // pointer to the flag
  int *finished_;

  AsyncReadCtx(char *data, void *spdk_buffer, const size_t &size_in_bytes, int *finished)
  : data_(data), spdk_buffer_(spdk_buffer), size_in_bytes_(size_in_bytes), finished_(finished)
  {}
};

/** async write context */
struct AsyncWriteCtx
{
  // spdk buffer, just for collection
  void *spdk_buffer_;
  int *finished_;

  AsyncWriteCtx(void *spdk_buffer, int *finished)
  : spdk_buffer_(spdk_buffer), finished_(finished)
  {}
};

/** async callback functions */

void WriteComplete(void *async_ctx, NoFOpAck r);
void ReadComplete(void *async_ctx, NoFOpAck r);

typedef void (*CompleteFunction)(void* async_ctx, NoFOpAck r);

// class NoFDBSSTableManager;
class NoFDBSSTableBuilder;
// class NoFDBSSTableAllocator;

class NoFDBSSTable 
{
public:
  NoFDBSSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info, NoFDBSSTableAllocator* sstable_allocator);
  virtual ~NoFDBSSTable();

  /** functions to be overidden */

  virtual Status ReadSSTable(Slice* sstable, const SSMetaData& meta) = 0;
  virtual Status Get(const InternalKeyComparator& icmp, const Slice& key,
                     std::string* value, const SSMetaData& meta,
                     EntryStatus* entry) = 0;
  virtual NoFDBSSTableBuilder* NewBuilder(SSMetaData* meta) = 0;
  virtual Status WriteSSTable(const Slice& content, SSMetaData* meta, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) = 0;
  virtual Status WriteSSTable(const Slice& content, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp = nullptr, SSTableIndexCompressed** iterator = nullptr) = 0;
  virtual Iterator* NewIterator(const SSMetaData& meta, const Comparator* cmp) = 0;
  virtual Iterator* NewIteratorForIndexCache(const SSMetaData& meta, const Comparator* cmp) = 0;
  virtual Status GetNewIterators(const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators) = 0;
  // virtual Status Recover() = 0;
  // general delete function
  virtual Status DeleteSSTable(const uint8_t &level, const SSMetaData &meta);

  /** nof client write request encapsulation function */

  /** 
   * @brief pre-process of sending write op to SPDK
   * @param lba_max_range lba_start and lba_end, and the data length should smaller than this
   * @param lba_offset data length in unit of block. value should be passed back to upper
   * @param data is a pointer pointing to data start addr, content.data()
   * @param data_size is the size of data, content.size(), should be alligned!!!
   * @param is_async is async or not. default: true. !!!currently no use!!!
   */
  Status DoWrite(const std::pair<uint64_t, uint64_t> &lba_max_range, uint64_t &lba_offset, 
                 const char* data, const size_t data_size, bool is_async = true,
                 bool is_batch_flush = false,
                 std::vector<NoFIORequest*>* batch_ios = nullptr,
                 bool is_submit = false,
                 NoFIOEngineSource source = NoFIOEngineSource::Other);
  
  /** 
   * @brief sub-function of sending write op to SPDK, invoke nof client's interface
   * @param lba_start_in_bytes start address, unit in bytes
   * @param spdk_buffer memory region allocated by SPDK
   * @param size_alligned alligned size
   * @param is_async is async or not
   */
  Status DoWriteSPDK(const uint64_t lba_start_in_bytes, void *spdk_buffer,
                     const size_t size_alligned, bool is_async,
                     NoFIOEngineSource source = NoFIOEngineSource::Other);

  /** nof client read request encapsulation function */

  /** 
   * @brief pre-process of sending read op to SPDK
   * @param lba_max_range lba_start and lba_end, and the data length should smaller than this
   * @param lba_offset data length in unit of block
   * @param data is a read buffer
   * @param is_async is async or not. default: false
   */
  Status DoRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, 
                char* data, bool is_async = false,
                NoFIOEngineSource source = NoFIOEngineSource::User);

  /** 
   * @brief sub-function of sending read op to SPDK, invoke nof client's interface
   * @param lba_start_in_bytes start address, unit in bytes
   * @param spdk_buffer memory region allocated by SPDK
   * @param size_alligned alligned size
   * @param data a pointer from upper, to fill it with data read from nof
   * @param is_async is async or not. default: false
   */
  Status DoReadSPDK(const uint64_t lba_start_in_bytes, void *spdk_buffer, const size_t size_alligned, 
                    char *data, bool is_async = false,
                    NoFIOEngineSource source = NoFIOEngineSource::User);

  virtual NoFDBDiagnostics GetDiagnostics() const = 0;

  uint64_t GetFlushWriteBytes(){
    return this->_flush_write_bytes;
  }
  uint64_t GetCompactionWriteBytes(){
    return this->_compaction_write_bytes;
  }

protected:
  // allocator to allocate and collect LBAs
  NoFDBSSTableAllocator* sstable_allocator_;
  // provide interface of write/read
  NoFClient *nof_client_;

  /** LBA, NoF related params */
  uint64_t lba_size_;
  uint64_t max_xfer_size_;
  std::atomic<uint64_t> _flush_write_bytes;
  std::atomic<uint64_t> _compaction_write_bytes;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_SSTABLE_H
