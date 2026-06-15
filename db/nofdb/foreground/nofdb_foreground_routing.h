#ifndef NOFDB_FOREGROUND_ROUTING_H
#define NOFDB_FOREGROUND_ROUTING_H

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBForegroundRoute {
  uint32_t owner_id = 0;
  bool caller_thread_is_owner = false;
};

Status NoFDBResolveTrustedForegroundOwner(uint64_t owner_thread_id,
                                          uint32_t owner_count,
                                          NoFDBForegroundRoute* route);

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_ROUTING_H
