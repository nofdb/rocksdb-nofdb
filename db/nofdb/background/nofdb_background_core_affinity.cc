#include "db/nofdb/background/nofdb_background_core_affinity.h"

#include <cstring>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#elif defined(__APPLE__)
#include <pthread.h>
#endif

namespace ROCKSDB_NAMESPACE {

Status NoFDBBindCurrentThreadToCore(int core_id, std::string* error_detail) {
#if defined(__linux__)
  cpu_set_t cpu_set;
  CPU_ZERO(&cpu_set);
  CPU_SET(core_id, &cpu_set);

  const int rc =
      pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpu_set);
  if (rc != 0) {
    if (error_detail != nullptr) {
      *error_detail = std::strerror(rc);
    }
    return Status::IOError("failed to bind NoFDB background worker");
  }
  if (error_detail != nullptr) {
    error_detail->clear();
  }
  return Status::OK();
#else
  if (error_detail != nullptr) {
    *error_detail = "thread affinity is not supported on this platform";
  }
  (void)core_id;
  return Status::NotSupported(
      "NoFDB background worker affinity is unsupported");
#endif
}

void NoFDBSetCurrentThreadName(const char* name) {
#if defined(__linux__)
  prctl(PR_SET_NAME, name, 0, 0, 0);
#elif defined(__APPLE__)
  pthread_setname_np(name);
#else
  (void)name;
#endif
}

}  // namespace ROCKSDB_NAMESPACE
