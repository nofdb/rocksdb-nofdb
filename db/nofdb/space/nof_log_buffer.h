#pragma once
#ifndef NOF_LOG_BUFFER_H
#define NOF_LOG_BUFFER_H

#include <string>
#include <spdk/env.h>
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/space/nof_log_common.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

class NOFLogBuffer {
public:
  NOFLogBuffer(size_t size, uint64_t lba_size);
  
  NOFLogBuffer(const NOFLogBuffer &) = delete;
  NOFLogBuffer &operator=(const NOFLogBuffer &) = delete;
  
  ~NOFLogBuffer();
  
  inline size_t GetBufferSize() const { return _backed_memory_size; }  // 内联函数，返回缓冲区的大小
  inline std::string DebugBufferString() const {  // 内联函数，返回缓冲区的字符串表示，用于调试
    return std::string((const char *)_backed_memory, _backed_memory_size);
  }
  
  NOFLOGStatus GetBuffer(void **buffer) const;  // 获取底层缓冲区的指针，返回状态码
  NOFLOGStatus WALGetBuffer(void **buffer, uint64_t wal_id, uint64_t size_per_wal, uint64_t& offset) const;  // 获取底层缓冲区的指针，返回状态码
  
  NOFLOGStatus AppendToBuffer(void *data, size_t *write_head, size_t size);  // 将数据追加到缓冲区，返回状态码
  NOFLOGStatus WriteToBuffer(void *data, size_t addr, size_t size);  // 将数据写入缓冲区指定地址，返回状态码
  NOFLOGStatus ReadFromBuffer(void *data, size_t addr, size_t size) const;  // 从缓冲区指定地址读取数据，返回状态码
  
  NOFLOGStatus ReallocBuffer(uint64_t size);  // 重新分配缓冲区内存，返回状态码
  
  NOFLOGStatus FreeBuffer();

private:
  uint64_t _lba_size;
  void* _backed_memory;  // 指向底层内存缓冲区的指针
  size_t _backed_memory_size;  // 底层内存缓冲区的大小
};
        

} //namespace NOF_LOG_NAMESPACE

}
#endif