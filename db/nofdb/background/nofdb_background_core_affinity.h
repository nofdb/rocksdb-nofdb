#ifndef NOFDB_BACKGROUND_CORE_AFFINITY_H
#define NOFDB_BACKGROUND_CORE_AFFINITY_H

#include <string>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBBindCurrentThreadToCore(int core_id, std::string* error_detail);
void NoFDBSetCurrentThreadName(const char* name);

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_CORE_AFFINITY_H
