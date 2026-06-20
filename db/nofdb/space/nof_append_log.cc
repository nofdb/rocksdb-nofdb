#include "db/nofdb/space/nof_append_log.h"

#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

NOFAppendLog::NOFAppendLog(const DeviceInfo& info, uint64_t min_lba,
                           uint64_t max_lba)
    : NOFLogRegion(info, min_lba, max_lba),
      _block_range(_max_lba - _min_lba),
      _space_left(_block_range * _lba_size),
      _write_head(_min_lba) {}

NOFLOGStatus NOFAppendLog::ReserveAppendRange(size_t size,
                                              uint64_t* byte_offset,
                                              uint64_t* lbas,
                                              bool alligned) {
  if (byte_offset == nullptr) {
    return NOFLOGStatus::InvalidArguments;
  }
  const uint64_t alligned_size = AllignSize(size, alligned);
  if (alligned && alligned_size != size) {
    return NOFLOGStatus::InvalidArguments;
  }
  if (nof_log_unlikely(!SpaceLeft(size, alligned))) {
    if (lbas != nullptr) {
      *lbas = 0;
    }
    *byte_offset = 0;
    NOFDB_LOG_ERROR("NOFAppendLog: No space to reserve append range\n");
    return NOFLOGStatus::IOError;
  }

  const uint64_t write_head_before = _write_head;
  const uint64_t used_blocks = alligned_size / _lba_size;
  _write_head += used_blocks;
  _space_left = _space_left - used_blocks * _lba_size;
  *byte_offset = write_head_before * _lba_size;
  if (lbas != nullptr) {
    *lbas = used_blocks;
  }
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFAppendLog::ResetAll() {
  _write_head = _min_lba;
  _space_left = _block_range * _lba_size;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFAppendLog::RecoverPointers(uint64_t write_head) {
  if (nof_log_unlikely(write_head < _min_lba || write_head > _max_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  _write_head = write_head;
  _space_left = (_max_lba - _write_head) * _lba_size;
  return NOFLOGStatus::Success;
}

bool NOFAppendLog::SpaceLeft(size_t size, bool alligned) const {
  const uint64_t alligned_size = AllignSize(size, alligned);
  return alligned_size <= _space_left;
}

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE
