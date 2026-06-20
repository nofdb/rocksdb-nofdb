#include "db/nofdb/space/nof_log.h"

#include <algorithm>

#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

NOFLogRegion::NOFLogRegion(const DeviceInfo& info, uint64_t min_lba,
                           uint64_t max_lba)
    : _info(info),
      _min_lba(std::max(min_lba, info.min_lba)),
      _max_lba(std::min(max_lba, info.max_lba)),
      _lba_size(info.lba_size) {
  if (nof_log_unlikely(_min_lba >= _max_lba)) {
    NOFDB_LOG_ERROR(
        "NOFLogRegion: invalid range(min_lba: %lu, max_lba: %lu)\n",
        _min_lba, _max_lba);
    _min_lba = _max_lba;
  }
}

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE
