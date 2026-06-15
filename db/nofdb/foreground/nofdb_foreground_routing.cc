#include "db/nofdb/foreground/nofdb_foreground_routing.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBResolveTrustedForegroundOwner(uint64_t owner_thread_id,
                                          uint32_t owner_count,
                                          NoFDBForegroundRoute* route) {
  if (route == nullptr) {
    return Status::InvalidArgument("invalid NoFDB foreground route output");
  }
  if (owner_count == 0) {
    return Status::InvalidArgument("NoFDB foreground owner count is zero");
  }
  if (owner_thread_id >= owner_count) {
    return Status::InvalidArgument("invalid NoFDB foreground owner id");
  }
  route->owner_id = static_cast<uint32_t>(owner_thread_id);
  route->caller_thread_is_owner = true;
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
