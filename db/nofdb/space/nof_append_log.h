#ifndef NOF_APPEND_LOG_H
#define NOF_APPEND_LOG_H

#include "db/nofdb/space/nof_log.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE {

class NOFAppendLog : public NOFLogRegion {
 public:
  NOFAppendLog(const DeviceInfo& info, uint64_t min_lba, uint64_t max_lba);
  ~NOFAppendLog() override = default;

  NOFLOGStatus ReserveAppendRange(size_t size, uint64_t* byte_offset,
                                  uint64_t* lbas = nullptr,
                                  bool alligned = true);
  NOFLOGStatus ResetAll();
  NOFLOGStatus RecoverPointers(uint64_t write_head);

  bool Empty() const { return _write_head == _min_lba; }
  uint64_t SpaceAvailable() const { return _space_left; }
  bool SpaceLeft(size_t size, bool alligned = true) const;

  uint64_t GetWriteHead() const { return _write_head; }
  uint64_t GetWriteTail() const { return _min_lba; }
  uint64_t GetLbaMax() const { return _max_lba; }
  uint64_t GetLbaMin() const { return _min_lba; }

 private:
  const uint64_t _block_range;
  uint64_t _space_left;
  uint64_t _write_head;
};

}  // namespace NOF_LOG_NAMESPACE

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOF_APPEND_LOG_H
