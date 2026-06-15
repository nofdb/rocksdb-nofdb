#ifndef NOF_LOG_H
#define NOF_LOG_H

#include <spdk/env.h>
#include <cstdint>
#include <string>
#include <string.h>
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/io/nof_op.h"
#include "db/nofdb/io/nof_common.h"
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/space/nof_log_buffer.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/io/nof_client.h"
#include "rocksdb/status.h"

#define NOF_LOG_NAMESPACE NOFLOG

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

class NOFLogRecoveryReader {
public:
  explicit NOFLogRecoveryReader(NoFClient* nof_client);
  NOFLogRecoveryReader(const NOFLogRecoveryReader&) = delete;
  NOFLogRecoveryReader& operator=(const NOFLogRecoveryReader&) = delete;
  ~NOFLogRecoveryReader();

  NOFLOGStatus Prepare(uint32_t max_outstanding = 1);
  NOFLOGStatus Read(uint64_t byte_offset, void* buffer, uint64_t size,
                    NoFIOEngineSource source = NoFIOEngineSource::WAL);
  void Cleanup();

private:
  NoFClient* _nof_client;
  NoFSubmitCheckOp _op;
  NoFIOHandle _handle;
  bool _prepared;
};

class NOFLog{
public:
  NOFLog(NoFClient* nof_client, const DeviceInfo& info, const uint64_t min_lba, 
                      const uint64_t max_lba);
  NOFLog(const NOFLog&) = delete;
  NOFLog &operator=(const NOFLog &) = delete;
  virtual ~NOFLog();
  
  virtual NOFLOGStatus Append(const std::string string, uint64_t *lbas = nullptr,
                           bool alligned = true) = 0;
  virtual NOFLOGStatus Append(const char *data, const size_t size,
                           uint64_t *lbas = nullptr, bool alligned = true) = 0;
  virtual NOFLOGStatus Append(const NOFLogBuffer& buffer, size_t addr, size_t size,
                           uint64_t *lbas = nullptr, bool alligned = true) = 0;
  virtual NOFLOGStatus Read(uint64_t lba, char *data, uint64_t size,
                         bool alligned = true) = 0;
  virtual NOFLOGStatus Read(uint64_t lba, NOFLogBuffer* buffer, size_t addr,
                         size_t size, bool alligned = true) = 0;
  virtual NOFLOGStatus ResetAll() = 0;
  virtual NOFLOGStatus RecoverPointers() = 0;

  virtual bool Empty() const = 0;
  virtual uint64_t SpaceAvailable() const = 0;
  virtual bool SpaceLeft(const size_t size, bool alligned = true) = 0;

  virtual uint64_t GetWriteHead() const = 0;
  virtual uint64_t GetWriteTail() const = 0;

  virtual uint8_t GetNumberOfReaders() const = 0;
  
  NOFLOGStatus AppendBlocking(uint64_t *lba, void* buffer,
                                   const uint64_t size, bool alligned);
  NOFLOGStatus WriteToSPDKDirect(uint64_t *lba, void *buffer, uint64_t size, bool is_sync = true);
  
  bool FindFreeAsycNr(uint64_t& chosed_asyc_nr);
  NOFLOGStatus LogAsyncAppend(uint64_t *lba, void* buffer,
                                   const uint64_t size, const uint64_t chosed_asyc_nr);
  NOFLOGStatus WriteToSPDKAsync(uint64_t* lba, void* buffer, uint64_t size, const uint64_t chosed_asyc_nr);
  NOFLOGStatus WALLogAsyncAppend(uint64_t* lba, void* buffer, uint64_t size, uint64_t alligned, complete_function complete, void* ctx);
  NOFLOGStatus WALWriteToSPDKAsync(uint64_t* lba, void* buffer, uint64_t size, complete_function complete, void* ctx);

  NOFLOGStatus FlushBuffer(uint64_t* lba, const NOFLogBuffer& buffer, uint64_t addr, uint64_t size, bool alligned, bool is_sync = true);

  NOFLOGStatus ReadWithRecoveryReader(NOFLogRecoveryReader* reader,
                                      uint64_t lba, void* buffer,
                                      uint64_t size);
  NOFLOGStatus DirectRead(const uint64_t lba, void* buffer, const uint64_t size, bool alligned);
  NOFLOGStatus ReadToBuffer(uint64_t lba, NOFLogBuffer* buffer, uint64_t addr, uint64_t size, bool alligned);

  size_t AllignSize(const size_t size, bool alligned = false){
    return alligned ? size : ((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size);
  }

protected:
  NoFClient* _nof_client;
  const DeviceInfo _info;
  uint64_t _min_lba;
  uint64_t _max_lba;
  const uint64_t _lba_size;
  const uint64_t _max_size_for_single_append;

  uint32_t _queue_depth;
  uint32_t _outstanding_requests;
  LogOperationCompletion** _async_completions;
  void **_async_buffer;
  bool _keep_async_buffer;
  size_t *_async_buffer_size;

  void* _memory_spill;
};
} //namespace NOF_LOG_NAMESPACE

}

#endif //NOF_LOG_H
