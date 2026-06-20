#ifndef NOFDB_IO_NOF_RECOVERY_IO_H
#define NOFDB_IO_NOF_RECOVERY_IO_H

#include <cstdint>

#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/io/nof_common.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBRecoveryIO {
 public:
  explicit NoFDBRecoveryIO(NoFClient* nof_client);
  NoFDBRecoveryIO(const NoFDBRecoveryIO&) = delete;
  NoFDBRecoveryIO& operator=(const NoFDBRecoveryIO&) = delete;
  ~NoFDBRecoveryIO();

  Status Prepare(uint32_t max_outstanding = 1);
  Status ReadRange(uint64_t byte_offset, void* buffer, uint64_t size,
                   NoFIOEngineSource source);
  Status Finish();
  NoFClient* nof_client() const { return nof_client_; }

 private:
  NoFClient* nof_client_ = nullptr;
  bool prepared_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_IO_NOF_RECOVERY_IO_H
