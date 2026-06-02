#include "nof_log_buffer.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

NOF_LOG_NAMESPACE::NOFLogBuffer::NOFLogBuffer(size_t size, uint64_t lba_size)
    : _lba_size(lba_size), _backed_memory(nullptr), _backed_memory_size(size) {
  _backed_memory_size =  ((_backed_memory_size + _lba_size - 1) / _lba_size) * _lba_size;
  if (_backed_memory_size != 0) {
    _backed_memory = spdk_dma_zmalloc(_backed_memory_size, _lba_size, nullptr);
  }
  if (_backed_memory == nullptr) {
    _backed_memory_size = 0;
  }
}

NOFLogBuffer::~NOFLogBuffer() {
  if (_backed_memory != nullptr && _backed_memory_size > 0) {
    spdk_dma_free(_backed_memory);
  }
}

NOFLOGStatus NOFLogBuffer::GetBuffer(void** buffer) const {
  if (nof_log_unlikely(_backed_memory == nullptr)) {
    NOFDB_LOG_ERROR("NOFLogBuffer: get buffer fail\n");
    return NOFLOGStatus::IOError;
  }
  *buffer = _backed_memory;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::WALGetBuffer(void** buffer, uint64_t wal_id, uint64_t size_per_wal, uint64_t& offset) const {
  if (nof_log_unlikely(_backed_memory == nullptr)) {
    NOFDB_LOG_ERROR("NOFLogBuffer: get buffer fail\n");
    return NOFLOGStatus::IOError;
  }
  *buffer = (char*)_backed_memory + wal_id * size_per_wal;
  offset = wal_id * size_per_wal;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::AppendToBuffer(void* data, size_t* write_head,
                                          size_t size) {
  if (nof_log_unlikely(*write_head + size > _backed_memory_size)) {
    NOFDB_LOG_ERROR("NOFLOgBuffer: out of buffer range\n");
    return NOFLOGStatus::InvalidArguments;
  }
  memmove((char *)_backed_memory + *write_head, data, size);
  *write_head += size;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::WriteToBuffer(void* data, size_t addr, size_t size) {
  if (nof_log_unlikely(addr + size > _backed_memory_size)) {
    NOFDB_LOG_ERROR("NOFLOgBuffer: out of buffer range\n");
    return NOFLOGStatus::InvalidArguments;
  }
  memmove((char *)_backed_memory + addr, data, size);
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::ReadFromBuffer(void* data, size_t addr,
                                          size_t size) const {
  if (nof_log_unlikely(addr + size > _backed_memory_size)) {
    NOFDB_LOG_ERROR("NOFLOgBuffer: out of buffer range\n");
    return NOFLOGStatus::InvalidArguments;
  }
  memmove(data, (char *)_backed_memory + addr, size);
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::ReallocBuffer(uint64_t size) {
  NOFLOGStatus status = NOFLOGStatus::Success;
  uint64_t alligned_size = ((size + _lba_size - 1) / _lba_size) * _lba_size;

  if (_backed_memory_size > 0 && _backed_memory_size > alligned_size) {
    return status;
  }

  char temp_buffer[_backed_memory_size];
  if (_backed_memory_size > 0) {
    memcpy(temp_buffer, _backed_memory, _backed_memory_size);
    if ((status = FreeBuffer()) != NOFLOGStatus::Success) {
      NOFDB_LOG_ERROR("NOFLOgBuffer: fail to free buffer\n");
      return status;
    }
  }

  _backed_memory = spdk_dma_zmalloc(alligned_size, _lba_size, nullptr);
  if (nof_log_unlikely(_backed_memory == nullptr)) {
    _backed_memory_size = 0;
    NOFDB_LOG_ERROR("NOFLOgBuffer: fail to realloc buffer\n");
    return NOFLOGStatus::IOError;
  }
  if (_backed_memory_size > 0) {
    memcpy(_backed_memory, temp_buffer, _backed_memory_size);
  }
  _backed_memory_size = alligned_size;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFLogBuffer::FreeBuffer() {
  if (_backed_memory_size == 0) {
    return NOFLOGStatus::Success;
  }
  spdk_dma_free(_backed_memory);
  _backed_memory = nullptr;
  _backed_memory_size = 0;
  return NOFLOGStatus::Success;
}

} //namespace NOF_LOG_NAMESPACE

}