#include "nof_log.h"

#include <limits>

#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{
  NOFLogRecoveryReader::NOFLogRecoveryReader(NoFClient* nof_client)
      : _nof_client(nof_client), _handle(), _prepared(false) {}

  NOFLogRecoveryReader::~NOFLogRecoveryReader() { Cleanup(); }

  NOFLOGStatus NOFLogRecoveryReader::Prepare(uint32_t max_outstanding) {
    if (_nof_client == nullptr) {
      return NOFLOGStatus::InvalidArguments;
    }
    if (_prepared) {
      return NOFLOGStatus::Success;
    }
    if (_nof_client->prepare_local_io(max_outstanding) != 0) {
      return NOFLOGStatus::IOError;
    }
    _prepared = true;
    return NOFLOGStatus::Success;
  }

  NOFLOGStatus NOFLogRecoveryReader::Read(uint64_t byte_offset, void* buffer,
                                          uint64_t size,
                                          NoFIOEngineSource source) {
    if (_nof_client == nullptr || buffer == nullptr || size == 0 ||
        size > std::numeric_limits<uint32_t>::max()) {
      return NOFLOGStatus::InvalidArguments;
    }
    NOFLOGStatus status = Prepare(1);
    if (status != NOFLOGStatus::Success) {
      return status;
    }
    _handle.impl = nullptr;
    if (_nof_client->submit_prepared_local_read(
            &_op, byte_offset, static_cast<uint32_t>(size), buffer, &_handle,
            source) != 0) {
      return NOFLOGStatus::IOError;
    }
    for (;;) {
      _nof_client->poll_local_completions(0);
      NoFIOCompletionStatus completion =
          _nof_client->check_local_completion(_handle);
      if (completion == NoFIOCompletionStatus::InProgress) {
        port::AsmVolatilePause();
        continue;
      }
      _nof_client->reap_prepared_local_io(&_handle);
      _handle.impl = nullptr;
      if (completion == NoFIOCompletionStatus::Succeeded) {
        return NOFLOGStatus::Success;
      }
      return NOFLOGStatus::IOError;
    }
  }

  void NOFLogRecoveryReader::Cleanup() {
    if (_handle.impl != nullptr && _nof_client != nullptr) {
      _nof_client->reap_prepared_local_io(&_handle);
      _handle.impl = nullptr;
    }
    if (_prepared && _nof_client != nullptr) {
      _nof_client->finish_local_io_epoch();
      _prepared = false;
    }
  }

  NOFLog::NOFLog(NoFClient* nof_client, const DeviceInfo& info, const uint64_t min_lba, 
                    const uint64_t max_lba)
  : _nof_client(nof_client),
    _info(info),
    _min_lba(std::max(min_lba, info.min_lba)),
    _max_lba(std::min(max_lba, info.max_lba)),
    _lba_size(info.lba_size),
    _max_size_for_single_append(AllignSize(info.max_size_for_single_append, false)),
    _queue_depth(NoFDBConfig::wal_iodepth),
    _outstanding_requests(0),
    _async_buffer(nullptr),
    _keep_async_buffer(NoFDBConfig::wal_preserve_dma),
    _async_buffer_size(nullptr),
    _memory_spill(nullptr){
      if(nof_log_unlikely(_min_lba >= _max_lba)){
        NOFDB_LOG_ERROR("NOFLog: The range of log is incorrect(min_lba: %lu, max_lba: %lu)\n", _min_lba, _max_lba);
        _min_lba = _max_lba;
      }
      _async_buffer = (void**)(new char **[_queue_depth]);
      _async_buffer_size = new size_t[_queue_depth];
      _async_completions = new LogOperationCompletion* [_queue_depth];
      for(uint32_t i = 0; i < _queue_depth; i++){
        _async_buffer[i] = nullptr;
        _async_completions[i] = nullptr;
        _async_buffer_size[i] = 0;
      }
      _memory_spill = spdk_dma_zmalloc(_lba_size, _lba_size, nullptr);
    }

  NOFLog::~NOFLog() {
    if(_outstanding_requests){
      NOFDB_LOG_ERROR("NOFLog: destroying log with outstanding async write requests\n");
    }

    if(_keep_async_buffer && _async_buffer != nullptr){
      for(uint32_t i = 0; i < _queue_depth; i++){
        if(_async_buffer[i] != nullptr){
          free(_async_buffer[i]);
        }
      }
    }
    delete[] _async_buffer;
    delete[] _async_buffer_size;
    if(_memory_spill != nullptr){
      spdk_dma_free(_memory_spill);
    }
  }

  NOFLOGStatus NOFLog::WriteToSPDKDirect(uint64_t* lba, void* buffer,
                                     uint64_t size, bool is_sync) {
    uint64_t offset = (*lba) * _lba_size;
    LogOperationCompletion* completion = new LogOperationCompletion;
    completion->finished = false;
    completion->error_code = 0;
    //NOFDB_LOG_INFO("WriteToSPDKDirect lba: %lu, buffer_addr: %p, size: %lu\n", *lba, buffer, size);
    //sleep(3);//暂时以这种形式避免nof队列溢出
    _nof_client->submit_background_replicated_write<complete_function, LogOperationCompletion*>(
        offset, size, buffer, LogCompleteFunction, completion,
        NoFIOEngineSource::WAL);
    if(is_sync){
      while(!completion->finished.load(std::memory_order_acquire)){  //SPDK需要一个后台线程不断轮询完成队列，否则会造成死锁&&似乎会与rocksdb自带的线程管理逻辑冲突
      }
      delete completion;
    }
    *lba = *lba + size / _lba_size;
    return NOFLOGStatus::Success;
  }

  bool NOFLog::FindFreeAsycNr(uint64_t& chosed_asyc_nr) {
    for(uint32_t i = 0; i < _queue_depth; i++){
      if(_async_completions[i] == nullptr){
        chosed_asyc_nr = i;
        return true;
      }
      if(_async_completions[i]->finished){
        if(!_keep_async_buffer){
          spdk_dma_free(_async_buffer[i]);
          _async_buffer[i] = nullptr;
        }
        delete _async_completions[i];
        _async_completions[i] = nullptr;
        chosed_asyc_nr = i;
        _outstanding_requests++;
        return true;
      }
    }
    return false;
  }

  NOFLOGStatus NOFLog::LogAsyncAppend(uint64_t* lba, void* buffer,
                                      const uint64_t size, const uint64_t chosed_asyc_nr) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    if(nof_log_unlikely(chosed_asyc_nr < 0 || chosed_asyc_nr >= _queue_depth)){
      NOFDB_LOG_ERROR("NOFLog: choed_asyc_nr is out of Async_queue\n");
      return NOFLOGStatus::InvalidArguments;
    }
    uint64_t begin_lba = *lba;
    if(nof_log_unlikely(begin_lba < _min_lba ||
                        begin_lba + (size / _lba_size) >= _max_lba ||
                        size != ((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size))){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }
    if(nof_log_unlikely(size > _max_size_for_single_append)){
      NOFDB_LOG_ERROR("NOFLOg: async_size should small than max_size for_single_append\n");
      return NOFLOGStatus::InvalidArguments;
    }
    if(_keep_async_buffer && _async_buffer_size[chosed_asyc_nr] < size){
      if(_async_buffer[chosed_asyc_nr] != nullptr){
        spdk_dma_free(_async_buffer[chosed_asyc_nr]);
      }
      _async_buffer[chosed_asyc_nr] = spdk_dma_zmalloc(size, _lba_size, NULL);
      _async_buffer_size[chosed_asyc_nr] = size;
    }else if(!_keep_async_buffer){
      _async_buffer[chosed_asyc_nr] = spdk_dma_zmalloc(size, _lba_size, NULL);
      _async_buffer_size[chosed_asyc_nr] = size;
    }else{
      memset(_async_buffer[chosed_asyc_nr], 0, _async_buffer_size[chosed_asyc_nr]);
    }
    if(nof_log_unlikely(_async_buffer[chosed_asyc_nr] == nullptr)){
      NOFDB_LOG_ERROR("NOFLog: async_buffer alloc fail\n");
      return NOFLOGStatus::MemoryError;
    }
    memcpy(_async_buffer[chosed_asyc_nr], buffer, size);
    if(_async_completions[chosed_asyc_nr] != nullptr){
      delete _async_completions[chosed_asyc_nr];
    }
    _async_completions[chosed_asyc_nr] = new LogOperationCompletion;
    _async_completions[chosed_asyc_nr]->finished = false;
    status = WriteToSPDKAsync(&begin_lba, _async_buffer[chosed_asyc_nr], size, chosed_asyc_nr);
    _outstanding_requests++;

    *lba = begin_lba;
    return status;
  }

  NOFLOGStatus NOFLog::WriteToSPDKAsync(uint64_t* lba, void* buffer,
                                        uint64_t size, const uint64_t chosed_asyc_nr) {
    uint64_t offset = (*lba) * _lba_size;
    _nof_client->submit_background_replicated_write<complete_function, LogOperationCompletion*>(
        offset, size, buffer, LogCompleteFunction, _async_completions[chosed_asyc_nr],
        NoFIOEngineSource::WAL);
    *lba = *lba + size / _lba_size;
    return NOFLOGStatus::Success;
  }

  NOFLOGStatus NOFLog::WALLogAsyncAppend(uint64_t* lba, void* buffer,
                                         uint64_t size, uint64_t alligned,
                                         complete_function complete,
                                         void* ctx) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t begin_lba = *lba;
    if(nof_log_unlikely(begin_lba < _min_lba || 
                        begin_lba + (alligned_size / _lba_size) > _max_lba || 
                        (alligned && size != (((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size))))){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }
    if(alligned && size <= _max_size_for_single_append){
      status = WALWriteToSPDKAsync(&begin_lba, buffer, alligned_size, complete, ctx);
      if(nof_log_unlikely(status != NOFLOGStatus::Success)){
        NOFDB_LOG_ERROR("NOFLog: write to spdk error\n");
      }
      *lba = begin_lba;
    }else{  
      size_t dma_buffer_size = _max_size_for_single_append > alligned_size ? alligned_size : _max_size_for_single_append;
      void* dma_buffer = spdk_dma_zmalloc(dma_buffer_size, _lba_size, NULL);
      if(nof_log_unlikely(dma_buffer == nullptr)){
        NOFDB_LOG_ERROR("NOFLog: dma_buffer alloc fail\n");
        return NOFLOGStatus::MemoryError;
      }
  
      uint64_t start = 0;
      uint64_t step;
      while(start < size){
        if(start + dma_buffer_size >= alligned_size){
          step = alligned_size - start;
          memset(dma_buffer, 0, dma_buffer_size);
          memcpy(dma_buffer, (char*)buffer + start, size - start);
        }else{
          step = dma_buffer_size;
          memcpy(dma_buffer, (char*)buffer + start, step);
        }
        status = WriteToSPDKDirect(&begin_lba, dma_buffer, step, true);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
          NOFDB_LOG_ERROR("NOFLog: write to spdk error\n");
          break;
        }
        start = start + step;
      }
      spdk_dma_free(dma_buffer);
      *lba = begin_lba;
    }
    return status;
  }

  NOFLOGStatus NOFLog::WALWriteToSPDKAsync(uint64_t* lba, void* buffer, uint64_t size,
                                           complete_function complete, void* ctx) {
    uint64_t offset = (*lba) * _lba_size;
    _nof_client->submit_background_replicated_write<complete_function, WalOperationCompletion*>(
        offset, size, buffer, complete, (WalOperationCompletion*)ctx,
        NoFIOEngineSource::WAL);
    *lba = *lba + size / _lba_size;
    return NOFLOGStatus::Success;
  }

  NOFLOGStatus NOFLog::FlushBuffer(uint64_t* lba, const NOFLogBuffer& buffer,
                                   uint64_t addr, uint64_t size,
                                   bool alligned, bool is_sync) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t begin_lba = *lba;
    uint64_t buffer_size = buffer.GetBufferSize();
    if(nof_log_unlikely(begin_lba < _min_lba || 
                        begin_lba + (alligned_size / _lba_size) > _max_lba || 
                        (alligned && size != (((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size)))) || 
                        addr + alligned_size > buffer_size || addr < 0){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }

    void* buffer_ptr;
    if((status = buffer.GetBuffer(&buffer_ptr)) != NOFLOGStatus::Success){
      NOFDB_LOG_ERROR("NOFLog: fail to get the ptr of NOFLogBuffer\n");
      return status;
    }

    if(alligned_size != size){
      if(nof_log_unlikely(_memory_spill == nullptr)){
        NOFDB_LOG_ERROR("NOFLog: memory_spill is nullptr, can't flush buffer\n");
        return NOFLOGStatus::MemoryError;
      }
      uint64_t spill_size = _lba_size - (alligned_size - size);
      uint64_t full_blocks_size = alligned_size - _lba_size;
      if(full_blocks_size > 0){
        status = WriteToSPDKDirect(&begin_lba, (char*)buffer_ptr + addr, full_blocks_size, is_sync);
      }
      memset((char*)_memory_spill + spill_size, 0, _lba_size - spill_size);
      memcpy(_memory_spill, (char*)buffer_ptr + addr + full_blocks_size, spill_size);
      status = WriteToSPDKDirect(&begin_lba, _memory_spill, _lba_size, is_sync);
    }else{
      status = WriteToSPDKDirect(&begin_lba, (char*)buffer_ptr, alligned_size, is_sync);
    }
    *lba = begin_lba;
    return status;
  }

  NOFLOGStatus NOFLog::ReadWithRecoveryReader(NOFLogRecoveryReader* reader,
                                              uint64_t lba, void* buffer,
                                              uint64_t size) {
    if (reader == nullptr || buffer == nullptr || size == 0 ||
        size % _lba_size != 0) {
      return NOFLOGStatus::InvalidArguments;
    }
    if(nof_log_unlikely(lba < _min_lba ||
                        lba + (size / _lba_size) > _max_lba)){
      NOFDB_LOG_ERROR("NOFLog: recovery read out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }
    return reader->Read(lba * _lba_size, buffer, size, NoFIOEngineSource::WAL);
  }

  NOFLOGStatus NOFLog::DirectRead(const uint64_t lba, void* buffer,
                                  const uint64_t size, bool alligned) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    uint64_t alligned_size = AllignSize(size);
    uint64_t begin_lba = lba;
    if(nof_log_unlikely(begin_lba < _min_lba || 
                        begin_lba + (alligned_size / _lba_size) > _max_lba || 
                        (alligned && size != (((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size))))){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }

    size_t dma_buffer_size = _max_size_for_single_append > alligned_size ? alligned_size : _max_size_for_single_append;
    void* dma_buffer = spdk_dma_zmalloc(dma_buffer_size, _lba_size, NULL);
    if(nof_log_unlikely(dma_buffer == nullptr)){
      NOFDB_LOG_ERROR("NOFLog: dma_buffer alloc fail\n");
      return NOFLOGStatus::MemoryError;
    }

    NOFLogRecoveryReader reader(_nof_client);
    status = reader.Prepare(1);
    if(nof_log_unlikely(status != NOFLOGStatus::Success)){
      spdk_dma_free(dma_buffer);
      return status;
    }

    uint64_t start = 0;
    uint64_t step;
    uint64_t write_to_buffer_size;
    while(start < size){
      if(start + dma_buffer_size > alligned_size){
        step = alligned_size - start;
        write_to_buffer_size = size - start;
      }else{
        step = dma_buffer_size;
        write_to_buffer_size = start + dma_buffer_size > size ? size - start : dma_buffer_size;
      }

      status = ReadWithRecoveryReader(&reader, begin_lba, dma_buffer, step);
      if(nof_log_unlikely(status != NOFLOGStatus::Success)){
        NOFDB_LOG_ERROR("NOFLog: DirectRead fails\n");
        break;
      }else{
        memcpy((char*)buffer + start, dma_buffer, write_to_buffer_size);
      }
      start = start + step;
      begin_lba = begin_lba + step / _lba_size;
    }
    spdk_dma_free(dma_buffer);
    return status;
  }

  NOFLOGStatus NOFLog::ReadToBuffer(uint64_t lba, NOFLogBuffer* buffer,
                                    uint64_t addr, uint64_t size,
                                    bool alligned) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t begin_lba = lba;
    uint64_t buffer_size = buffer->GetBufferSize();
    if(nof_log_unlikely(begin_lba < _min_lba || 
                        begin_lba + (alligned_size / _lba_size) > _max_lba || 
                        (alligned && size != (((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size)))) || 
                        addr + alligned_size > buffer_size || addr < 0){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }

    void* buffer_ptr;
    if((status = buffer->GetBuffer(&buffer_ptr)) != NOFLOGStatus::Success){
      NOFDB_LOG_ERROR("NOFLog: fail to get the ptr of NOFLogBuffer\n");
      return status;
    }

    NOFLogRecoveryReader reader(_nof_client);
    status = reader.Prepare(1);
    if(nof_log_unlikely(status != NOFLOGStatus::Success)){
      return status;
    }

    if(alligned_size != size){
      if(nof_log_unlikely(_memory_spill == nullptr)){
        NOFDB_LOG_ERROR("NOFLog: memory_spill is nullptr, can't flush buffer\n");
        return NOFLOGStatus::MemoryError;
      }
      uint64_t spill_size = _lba_size - (alligned_size - size);
      uint64_t full_blocks_size = alligned_size - _lba_size;
      if(full_blocks_size > 0){
        status = ReadWithRecoveryReader(&reader, begin_lba,
                                        (char*)buffer_ptr + addr,
                                        full_blocks_size);
      }
      if(status == NOFLOGStatus::Success){
        status = ReadWithRecoveryReader(
            &reader, begin_lba + full_blocks_size / _lba_size, _memory_spill,
            _lba_size);
      }
      if(status == NOFLOGStatus::Success){
        memcpy((char*)buffer_ptr + addr + full_blocks_size, _memory_spill, spill_size);
      }
    }else{
      status = ReadWithRecoveryReader(&reader, begin_lba,
                                      (char*)buffer_ptr + addr, alligned_size);
    }
    return status;
  }

  NOFLOGStatus NOFLog::AppendBlocking(uint64_t* lba, void* buffer,
                                    const uint64_t size, bool alligned) {
    NOFLOGStatus status = NOFLOGStatus::Success;
    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t begin_lba = *lba;
    if(nof_log_unlikely(begin_lba < _min_lba || 
                        begin_lba + (alligned_size / _lba_size) > _max_lba || 
                        (alligned && size != (((size / _lba_size) * _lba_size + !!(size % _lba_size) * _lba_size))))){
      NOFDB_LOG_ERROR("NOFLog: Out of log range\n");
      return NOFLOGStatus::InvalidArguments;
    }
    if(alligned && size <= _max_size_for_single_append){
      status = WriteToSPDKDirect(&begin_lba, buffer, alligned_size);
      if(nof_log_unlikely(status != NOFLOGStatus::Success)){
        NOFDB_LOG_ERROR("NOFLog: write to spdk error\n");
      }
      *lba = begin_lba;
    }else{  
      size_t dma_buffer_size = _max_size_for_single_append > alligned_size ? alligned_size : _max_size_for_single_append;
      void* dma_buffer = spdk_dma_zmalloc(dma_buffer_size, _lba_size, NULL);
      if(nof_log_unlikely(dma_buffer == nullptr)){
        NOFDB_LOG_ERROR("NOFLog: dma_buffer alloc fail\n");
        return NOFLOGStatus::MemoryError;
      }
  
      uint64_t start = 0;
      uint64_t step;
      while(start < size){
        if(start + dma_buffer_size >= alligned_size){
          step = alligned_size - start;
          memset(dma_buffer, 0, dma_buffer_size);
          memcpy(dma_buffer, (char*)buffer + start, size - start);
        }else{
          step = dma_buffer_size;
          memcpy(dma_buffer, (char*)buffer + start, step);
        }

        status = WriteToSPDKDirect(&begin_lba, dma_buffer, step);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
          NOFDB_LOG_ERROR("NOFLog: write to spdk error\n");
          break;
        }
        start = start + step;
      }
      spdk_dma_free(dma_buffer);
      *lba = begin_lba;
    }
    return status;
  }
}  // namespace NOF_LOG_NAMESPACE

}
