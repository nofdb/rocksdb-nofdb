#include "nof_append_log.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{
NOFAppendLog::NOFAppendLog(NoFClient* nof_client, const DeviceInfo& info, const uint64_t min_lba,
                           const uint64_t max_lba)
            : NOFLog(nof_client, info, min_lba, max_lba),
              _block_range(_max_lba - _min_lba),
              _space_left(_block_range * _lba_size), _write_head(_min_lba){}

NOFAppendLog::~NOFAppendLog(){ Sync(); }

NOFLOGStatus NOFAppendLog::Append(const std::string string, uint64_t* lbas,
                                  bool alligned) {
  return Append(string.data(), string.size(), lbas, alligned);
}

NOFLOGStatus NOFAppendLog::Append(const char* data, const size_t size,
                                  uint64_t* lbas, bool alligned) {
  NOFLOGStatus status;
  if(nof_log_unlikely(!SpaceLeft(size, alligned))){
    if(lbas != nullptr){
        *lbas = 0;
    }
    NOFDB_LOG_ERROR("NOFAppendLog: No space to store data\n");
    return NOFLOGStatus::IOError;
  }

  uint64_t write_head_before = _write_head;
  status = DirectAppend(&_write_head, (void*)data, size, alligned);
  uint64_t used_blocks = _write_head - write_head_before;
  if(lbas != nullptr){
    *lbas = used_blocks;
  }
  _space_left = _space_left - used_blocks * _lba_size;
  return status;
}

NOFLOGStatus NOFAppendLog::Append(const NOFLogBuffer& buffer, size_t addr,
                                  size_t size, uint64_t* lbas, bool alligned, bool add_flag) {
  NOFLOGStatus status;
  if(nof_log_unlikely(!SpaceLeft(size, alligned))){
    if(lbas != nullptr){
        *lbas = 0;
    }
    NOFDB_LOG_ERROR("NOFAppendLog: No space to store data\n");
    return NOFLOGStatus::IOError;
  }

  uint64_t write_head_before = _write_head;
  status = FlushBuffer(&_write_head, buffer, addr, size, alligned);
  uint64_t used_blocks = _write_head - write_head_before;
  if(lbas != nullptr){
    *lbas = used_blocks;
  }
  _space_left = _space_left - used_blocks * _lba_size;
  return status;
}

NOFLOGStatus NOFAppendLog::AsyncAppend(const char* data, const size_t size,
                                       uint64_t* lbas, bool alligned) {
  NOFLOGStatus status;
  if(nof_log_unlikely(!SpaceLeft(size, alligned))){
    if(lbas != nullptr){
        *lbas = 0;
    }
    NOFDB_LOG_ERROR("NOFAppendLog: No space to store data\n");
    return NOFLOGStatus::IOError;
  }

  uint64_t alligned_size = AllignSize(size, alligned);
  uint64_t used_blocks = alligned_size / _lba_size;
  bool can_async = used_blocks < _max_size_for_single_append;
  uint64_t chosed_asyc_nr = 0;
  if(!can_async){
    status = Sync();
    status = DirectAppend(&_write_head, (void*)data, size, alligned);
  }else{
    while(true){
      if(FindFreeAsycNr(chosed_asyc_nr)){
        break;
      }
    }
    status = LogAsyncAppend(&_write_head, (void*)data, alligned_size, chosed_asyc_nr);
  }

  if(lbas != nullptr){
    *lbas = used_blocks;
  }
  _space_left = _space_left - used_blocks * _lba_size;
  return status;
}

NOFLOGStatus NOFAppendLog::WALAsyncAppend(const char* data, const size_t size,
                                          uint64_t* lbas, bool alligned,
                                          complete_function complete,
                                          void* ctx) {
  NOFLOGStatus status;
  if(nof_log_unlikely(!SpaceLeft(size, alligned))){
    if(lbas != nullptr){
        *lbas = 0;
    }
    NOFDB_LOG_ERROR("NOFAppendLog: No space to store data\n");
    return NOFLOGStatus::IOError;
  }

  uint64_t write_head_before = _write_head;
  status = WALLogAsyncAppend(&_write_head, (void*)data, size, alligned, complete, ctx);
  uint64_t used_blocks = _write_head - write_head_before;

  if(lbas != nullptr){
    *lbas = used_blocks;
  }
  _space_left = _space_left - used_blocks * _lba_size;
  return status;
}

NOFLOGStatus NOFAppendLog::ReserveAppendRange(const size_t size,
                                              uint64_t* byte_offset,
                                              uint64_t* lbas,
                                              bool alligned) {
  if (byte_offset == nullptr) {
    return NOFLOGStatus::InvalidArguments;
  }
  const uint64_t alligned_size = AllignSize(size, alligned);
  if (alligned && alligned_size != size) {
    return NOFLOGStatus::InvalidArguments;
  }
  if(nof_log_unlikely(!SpaceLeft(size, alligned))){
    if(lbas != nullptr){
        *lbas = 0;
    }
    *byte_offset = 0;
    NOFDB_LOG_ERROR("NOFAppendLog: No space to reserve append range\n");
    return NOFLOGStatus::IOError;
  }

  const uint64_t write_head_before = _write_head;
  const uint64_t used_blocks = alligned_size / _lba_size;
  _write_head += used_blocks;
  _space_left = _space_left - used_blocks * _lba_size;
  *byte_offset = write_head_before * _lba_size;
  if(lbas != nullptr){
    *lbas = used_blocks;
  }
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFAppendLog::Sync() {
  NOFLOGStatus status = NOFLOGStatus::Success;
  if(_async_completions == nullptr){
    return status;
  }

  for(uint32_t i = 0; i < _queue_depth; i++){
    if(_async_completions[i] == nullptr){
      continue;
    }
    if(!_keep_async_buffer){
      free(_async_buffer[i]);
      _async_buffer[i] = nullptr;
      _async_buffer_size[i] = 0;
    }
    delete _async_completions[i];
    _async_completions[i] = nullptr;
    _outstanding_requests--;
  }
  return status;
}

NOFLOGStatus NOFAppendLog::Read(uint64_t lba, char* data, uint64_t size,
                                bool alligned) {
  NOFLOGStatus status;
  uint64_t alligned_size = AllignSize(size, alligned);
  uint64_t lba_nums = alligned_size / _lba_size;
  if(nof_log_unlikely(!IsValidAddress(lba, lba_nums))){
    NOFDB_LOG_ERROR("NOFLog: can't read the address out of range\n");
    return NOFLOGStatus::InvalidArguments;
  }
  status = DirectRead(lba, data, size, alligned);
  return status;
}

NOFLOGStatus NOFAppendLog::Read(uint64_t lba, NOFLogBuffer* buffer, size_t addr,
                                size_t size, bool alligned) {
  NOFLOGStatus status;
  uint64_t alligned_size = AllignSize(size, alligned);
  uint64_t lba_nums = alligned_size / _lba_size;
  if(nof_log_unlikely(!IsValidAddress(lba, lba_nums))){
    NOFDB_LOG_ERROR("NOFLog: can't read the address out of range\n");
    return NOFLOGStatus::InvalidArguments;
  }
  status = ReadToBuffer(lba, buffer, addr, size, alligned);
  return status;
}

NOFLOGStatus NOFAppendLog::ReadAll(std::string& out) {
  NOFLOGStatus status = NOFLOGStatus::Success;
  size_t size_needed = (GetWriteHead() - GetWriteTail()) * _lba_size;
  if(nof_log_unlikely(size_needed == 0)){
    NOFDB_LOG_ERROR("NOFLog: can't read empty log\n");
    return NOFLOGStatus::InvalidArguments;
  }
  char* data = new char[size_needed + 1];
  memset(data, 0, size_needed + 1);
  status = DirectRead(GetWriteTail(), data, size_needed, true);
  if(nof_log_unlikely(status != NOFLOGStatus::Success)){
    NOFDB_LOG_ERROR("NOFLOg: readall fail\n");
    return status;
  }
  out.append(data, size_needed);
  delete[] data;
  return status;
}

NOFLOGStatus NOFAppendLog::ReadAllForce(std::string& out) {
  NOFLOGStatus status = NOFLOGStatus::Success;
  size_t size_needed = (GetLbaMax() - GetLbaMin()) * _lba_size;
  if(nof_log_unlikely(size_needed == 0)){
    NOFDB_LOG_ERROR("NOFLog: can't read empty log\n");
    return NOFLOGStatus::InvalidArguments;
  }
  char* data = new char[size_needed + 1];
  status = DirectRead(GetLbaMin(), data, size_needed, true);
  if(nof_log_unlikely(status != NOFLOGStatus::Success)){
    NOFDB_LOG_ERROR("NOFLog: readall fail\n");
    return status;
  }
  out.append(data, size_needed);
  delete[] data;
  return status;
}

NOFLOGStatus NOFAppendLog::ResetAll() {
  NOFLOGStatus status = NOFLOGStatus::Success;
  _write_head = _min_lba;
  _space_left = _block_range * _lba_size;
  return status;
}

NOFLOGStatus NOFAppendLog::ResetAllForce() { return ResetAll(); }

NOFLOGStatus NOFAppendLog::RecoverPointers() { return NOFLOGStatus(); }

NOFLOGStatus NOFAppendLog::RecoverPointers(uint64_t write_head) {
  NOFLOGStatus status = NOFLOGStatus::Success;
  if(nof_log_unlikely(write_head < _min_lba || write_head > _max_lba)){
    status = NOFLOGStatus::InvalidArguments;
  }
  _write_head = write_head;
  _space_left = (_max_lba - _write_head) * _lba_size;
  return status;
}

bool NOFAppendLog::IsValidAddress(uint64_t lba, uint64_t lba_nums) {
  return lba > _min_lba && (lba + lba_nums) < _write_head;
}

bool NOFAppendLog::SpaceLeft(const size_t size, bool alligned) {
  uint64_t alligned_size = AllignSize(size, alligned);
  return alligned_size <= _space_left;
}
}  // namespace NOF_LOG_NAMESPACE
}
