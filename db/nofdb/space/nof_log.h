#ifndef NOF_LOG_H
#define NOF_LOG_H

#include <cstdint>

#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/space/nof_log_status.h"

#define NOF_LOG_NAMESPACE NOFLOG

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

class NOFLogRegion {
 public:
  NOFLogRegion(const DeviceInfo& info, uint64_t min_lba, uint64_t max_lba);
  NOFLogRegion(const NOFLogRegion&) = delete;
  NOFLogRegion& operator=(const NOFLogRegion&) = delete;
  virtual ~NOFLogRegion() = default;

 protected:
  uint64_t AllignSize(uint64_t size, bool alligned = false) const {
    return alligned ? size
                    : ((size / _lba_size) * _lba_size +
                       !!(size % _lba_size) * _lba_size);
  }

  const DeviceInfo _info;
  uint64_t _min_lba;
  uint64_t _max_lba;
  const uint64_t _lba_size;
};

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOF_LOG_H
