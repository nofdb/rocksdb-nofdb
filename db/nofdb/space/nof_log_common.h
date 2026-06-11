#ifndef NOF_LOG_COMMON_H
#define NOF_LOG_COMMON_H

#include <atomic>
#include <cstdint>
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/io/nof_common.h"
#include "db/nofdb/wal/rdma/rdma_control_block.h"

namespace ROCKSDB_NAMESPACE {

typedef struct{
   uint8_t status; //0:init 1:submit 2:finished
   void* buffer_addr;
   uint64_t error_code;
   NOFRdmaControlBlock* rdma_block;
   uint64_t offset_base;
} WalOperationCompletion;

namespace NOF_LOG_NAMESPACE{

#define nof_log_unlikely(cond) __builtin_expect((cond), 0)
#define nof_log_likely(cond) __builtin_expect(!!(cond), 1)

typedef void (*complete_function)(void* ctx, NoFOpAck ack);

typedef struct{
   std::atomic<bool> finished;
   uint64_t error_code;
   void* buffer = nullptr;
} LogOperationCompletion;

void LogCompleteFunction(void* ctx, NoFOpAck ack);

typedef struct {
   uint64_t lba_size;  //逻辑块的大小
   uint64_t lba_cap;   //设备上可用的逻辑块数量
   uint64_t min_lba;   //允许写入的最小逻辑块地址
   uint64_t max_lba;   //允许写入的最大逻辑块地址
   uint64_t max_size_for_single_append;    //SPDK单次写入最大大小，即spdk设置中的mdts
} DeviceInfo;

} //namespace NOF_LOG_NAMESPACE

}

#endif //NOF_LOG_COMMON_H
