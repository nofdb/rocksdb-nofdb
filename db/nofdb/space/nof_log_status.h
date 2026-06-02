#ifndef NOF_LOG_STATUS_H
#define NOF_LOG_STATUS_H

#include <cstdint>
#include "rocksdb/status.h"

#define NOF_LOG_NAMESPACE NOFLOG

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

enum class NOFLOGStatus {
  Success,
  InvalidArguments,
  IOError,
  DeviceError,
  MemoryError,
  NotAllocated,
  Unknown
};

Status FromStatus(NOFLOGStatus status);

} //namespace NOF_LOG_NAMESPACE

}

#endif //NOF_LOG_STATUS_H