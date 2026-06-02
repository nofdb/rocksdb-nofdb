#ifndef NOF_CIRCLE_LOG_H
#define NOF_CIRCLE_LOG_H

#include "nof_log.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

class NOFCircleLog: public NOFLog{
public:
  NOFCircleLog(NoFClient* nof_client, const DeviceInfo &info, const uint64_t min_lba, const uint64_t max_lba);
  ~NOFCircleLog() override;

  NOFLOGStatus Append(const NOFLogBuffer& buffer, size_t addr, size_t size,
                           uint64_t *lbas = nullptr, bool alligned = false, bool add_flag = false) override;
  NOFLOGStatus Append(const std::string string, uint64_t *lbas = nullptr, bool alligned = true) override { return NOFLOGStatus::Success; }
  NOFLOGStatus Append(const char *data, const size_t size, uint64_t *lbas = nullptr, bool alligned = true) override { return NOFLOGStatus::Success; }
  uint8_t GetNumberOfReaders() const override { return 1; }

  NOFLOGStatus Read(uint64_t lba, NOFLogBuffer *buffer, size_t addr,
                        size_t size, bool alligned = true) override;
  NOFLOGStatus Read(uint64_t lba, char *data, uint64_t size, bool alligned = true) override { return NOFLOGStatus::Success; }
  NOFLOGStatus ReadAllForce(std::string& out);

  NOFLOGStatus ResetAll() override;
  NOFLOGStatus ResetAllForce();
  NOFLOGStatus RecoverPointers() override;
  NOFLOGStatus RecoverPointers(uint64_t write_head, uint64_t write_tail);

  inline bool Empty() const override { return _write_head == _write_tail; }
  inline uint64_t SpaceAvailable() const override { return _space_left; }
  bool IsValidReadAddr(uint64_t lba, uint64_t lba_nums);
  bool IsValidWriteAddr(uint64_t lba, uint64_t lba_nums);
  bool SpaceLeft(const size_t size, bool alligned = false) override;

  inline uint64_t GetWriteHead() const override { return _write_head; }
  inline uint64_t GetWriteTail() const override { return _write_tail; }
  inline uint64_t GetLbaMax() { return _max_lba; }
  inline uint64_t GetLbaMin() { return _min_lba; }
  void RecalculateSpaceLeft();
  NOFLOGStatus ConsumeTail(uint64_t begin_lba, uint64_t end_lba);

private:
  const uint64_t _block_range;
  uint64_t _space_left;
  uint64_t _write_head;
  uint64_t _write_tail;
};
}

}

#endif //NOF_CIRCLE_LOG_H