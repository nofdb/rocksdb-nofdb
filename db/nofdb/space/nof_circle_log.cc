#include "db/nofdb/space/nof_circle_log.h"

#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

NOFCircleLog::NOFCircleLog(const DeviceInfo& info, uint64_t min_lba,
                           uint64_t max_lba)
    : NOFLogRegion(info, min_lba, max_lba),
      _block_range(_max_lba - _min_lba),
      _space_left(_block_range * _lba_size),
      _write_head(_min_lba),
      _write_tail(_min_lba) {}

bool NOFCircleLog::IsValidReadAddr(uint64_t lba, uint64_t lba_nums) const {
  const uint64_t write_head = GetWriteHead();
  const uint64_t write_tail = GetWriteTail();
  if (write_head >= write_tail) {
    if (nof_log_likely(lba >= write_tail && lba < write_head &&
                       lba + lba_nums > write_tail &&
                       lba + lba_nums <= write_head)) {
      return true;
    }
  } else {
    const uint64_t circle_tail = (lba + lba_nums) % _max_lba + _min_lba;
    if (nof_log_likely(
            (lba >= write_tail &&
             (circle_tail <= write_head || lba + lba_nums <= _max_lba)) ||
            (lba < write_head && lba + lba_nums <= write_head))) {
      return true;
    }
  }
  NOFDB_LOG_ERROR(
      "Addr out of range: lba %lu; lba_nums %lu; write_head %lu; "
      "write_tail %lu\n",
      lba, lba_nums, write_head, write_tail);
  return false;
}

bool NOFCircleLog::SpaceLeft(size_t size, bool alligned) const {
  const uint64_t alligned_size = AllignSize(size, alligned);
  return alligned_size <= _space_left;
}

void NOFCircleLog::RecalculateSpaceLeft() {
  uint64_t space;
  if (_write_head >= _write_tail) {
    const uint64_t space_end = _max_lba - _write_head;
    const uint64_t space_begin = _write_tail - _min_lba;
    space = space_begin + space_end;
  } else {
    space = _write_tail - _write_head;
  }
  _space_left = space * _lba_size;
}

NOFLOGStatus NOFCircleLog::ConsumeTail(uint64_t begin_lba,
                                       uint64_t end_lba) {
  if (nof_log_unlikely(begin_lba != _write_tail || end_lba < _min_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  if (!IsValidReadAddr(begin_lba, end_lba - begin_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  if (end_lba >= _max_lba) {
    _write_tail = end_lba % _max_lba + _min_lba;
  } else {
    _write_tail = end_lba;
  }
  RecalculateSpaceLeft();
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::SetWriteTailForOverwrite(
    uint64_t protected_tail_lba) {
  if (nof_log_unlikely(protected_tail_lba < _min_lba ||
                       protected_tail_lba >= _max_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  _write_tail = protected_tail_lba;
  RecalculateSpaceLeft();
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::PrepareAsyncAppendPlan(
    uint64_t encoded_size, bool alligned, NOFCircleLogAsyncAppendPlan* plan) {
  if (plan == nullptr) {
    return NOFLOGStatus::InvalidArguments;
  }
  plan->Reset();
  if (nof_log_unlikely(encoded_size == 0 ||
                       !SpaceLeft(encoded_size, alligned))) {
    NOFDB_LOG_ERROR("NOFCircleLog: No space to store async data\n");
    return NOFLOGStatus::IOError;
  }

  const uint64_t alligned_size = AllignSize(encoded_size, alligned);
  if (nof_log_unlikely(alligned_size != encoded_size)) {
    NOFDB_LOG_ERROR("NOFCircleLog: async append expects aligned input\n");
    return NOFLOGStatus::InvalidArguments;
  }
  const uint64_t write_lbas = alligned_size / _lba_size;
  uint64_t write_head_before = _write_head;
  uint64_t buffer_offset = 0;

  plan->encoded_size = encoded_size;
  plan->data_lbas = write_lbas;

  if (write_head_before + write_lbas > _max_lba &&
      _write_tail > _min_lba) {
    const uint64_t first_phase_size =
        (_max_lba - write_head_before) * _lba_size;
    if (first_phase_size > 0) {
      plan->segments[plan->segment_count++] =
          {write_head_before, buffer_offset, first_phase_size};
      buffer_offset += first_phase_size;
    }
    const uint64_t second_phase_size = encoded_size - first_phase_size;
    if (second_phase_size > 0) {
      plan->segments[plan->segment_count++] =
          {_min_lba, buffer_offset, second_phase_size};
    }
    write_head_before = _min_lba + second_phase_size / _lba_size;
  } else {
    plan->segments[plan->segment_count++] =
        {write_head_before, 0, encoded_size};
    write_head_before += write_lbas;
  }
  if (write_head_before == _max_lba) {
    write_head_before = _min_lba;
  }

  plan->final_write_head = write_head_before;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::CompleteAsyncAppend(
    const NOFCircleLogAsyncAppendPlan& plan) {
  if (nof_log_unlikely(plan.segment_count == 0 || plan.data_lbas == 0)) {
    return NOFLOGStatus::InvalidArguments;
  }
  _write_head = plan.final_write_head;
  _space_left = _space_left - plan.data_lbas * _lba_size;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::ResetAll() {
  _write_head = _write_tail = _min_lba;
  _space_left = (_max_lba - _min_lba) * _lba_size;
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::RecoverPointers(uint64_t write_head,
                                           uint64_t write_tail) {
  if (nof_log_unlikely(write_head < _min_lba || write_head >= _max_lba ||
                       write_tail < _min_lba || write_tail >= _max_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  _write_head = write_head;
  _write_tail = write_tail;
  RecalculateSpaceLeft();
  return NOFLOGStatus::Success;
}

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE
