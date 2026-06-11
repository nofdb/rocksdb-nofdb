#include "nof_log_common.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{
void LogCompleteFunction(void* ctx, NoFOpAck ack) {
  LogOperationCompletion* completion = (LogOperationCompletion*)ctx;
  if(completion->buffer != nullptr){
    spdk_dma_free(completion->buffer);
  }
  completion->finished.store(true, std::memory_order_release);
}
} //namespace NOF_LOG_NAMESPACE

}
