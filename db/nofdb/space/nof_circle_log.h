#ifndef NOF_CIRCLE_LOG_H
#define NOF_CIRCLE_LOG_H

#include <array>

#include "db/nofdb/space/nof_log.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

struct NOFCircleLogAsyncAppendSegment {
  uint64_t lba = 0;
  uint64_t buffer_offset = 0;
  uint64_t size = 0;
};

struct NOFCircleLogAsyncAppendPlan {
  static constexpr uint32_t kMaxSegments = 3;

  std::array<NOFCircleLogAsyncAppendSegment, kMaxSegments> segments{};
  uint32_t segment_count = 0;
  uint64_t data_lbas = 0;
  uint64_t final_write_head = 0;
  uint64_t encoded_size = 0;

  void Reset() {
    segments = {};
    segment_count = 0;
    data_lbas = 0;
    final_write_head = 0;
    encoded_size = 0;
  }
};

class NOFCircleLog : public NOFLogRegion {
 public:
  NOFCircleLog(const DeviceInfo& info, uint64_t min_lba, uint64_t max_lba);
  ~NOFCircleLog() override = default;

  NOFLOGStatus ResetAll();
  NOFLOGStatus RecoverPointers(uint64_t write_head, uint64_t write_tail);

  bool Empty() const { return _write_head == _write_tail; }
  uint64_t SpaceAvailable() const { return _space_left; }
  bool SpaceLeft(size_t size, bool alligned = false) const;

  uint64_t GetWriteHead() const { return _write_head; }
  uint64_t GetWriteTail() const { return _write_tail; }
  uint64_t GetLbaMax() const { return _max_lba; }
  uint64_t GetLbaMin() const { return _min_lba; }
  uint64_t GetLbaSize() const { return _lba_size; }

  void RecalculateSpaceLeft();
  NOFLOGStatus ConsumeTail(uint64_t begin_lba, uint64_t end_lba);
  NOFLOGStatus SetWriteTailForOverwrite(uint64_t protected_tail_lba);
  NOFLOGStatus PrepareAsyncAppendPlan(uint64_t encoded_size, bool alligned,
                                      NOFCircleLogAsyncAppendPlan* plan);
  NOFLOGStatus CompleteAsyncAppend(const NOFCircleLogAsyncAppendPlan& plan);

 private:
  bool IsValidReadAddr(uint64_t lba, uint64_t lba_nums) const;

  const uint64_t _block_range;
  uint64_t _space_left;
  uint64_t _write_head;
  uint64_t _write_tail;
};

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOF_CIRCLE_LOG_H
