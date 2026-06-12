#ifndef NOF_APPEND_LOG_H
#define NOF_APPEND_LOG_H

#include "nof_log.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

class NOFAppendLog: public NOFLog{
public:
  NOFAppendLog(NoFClient* nof_client, const DeviceInfo &info, const uint64_t min_lba, const uint64_t max_lba);
  ~NOFAppendLog() override;

  NOFLOGStatus Append(const std::string string, uint64_t *lbas = nullptr,
                   bool alligned = true) override;
  NOFLOGStatus Append(const char *data, const size_t size,
                   uint64_t *lbas = nullptr, bool alligned = true) override;
  NOFLOGStatus Append(const NOFLogBuffer& buffer, size_t addr, size_t size,
                           uint64_t *lbas = nullptr, bool alligned = true, bool add_flag = false) override;

  NOFLOGStatus AsyncAppend(const char *data, const size_t size,
                        uint64_t *lbas = nullptr, bool alligned = true);
  NOFLOGStatus WALAsyncAppend(const char *data, const size_t size,
                        uint64_t *lbas = nullptr, bool alligned = true,
                        complete_function complete = nullptr, void* ctx = nullptr);
  NOFLOGStatus ReserveAppendRange(const size_t size, uint64_t* byte_offset,
                                  uint64_t* lbas = nullptr,
                                  bool alligned = true);
  NOFLOGStatus Sync();

  NOFLOGStatus Read(uint64_t lba, char *data, uint64_t size, bool alligned = true) override;
  NOFLOGStatus Read(uint64_t lba, NOFLogBuffer *buffer, size_t addr,
                        size_t size, bool alligned = true) override;
  NOFLOGStatus ReadAll(std::string& out);
  NOFLOGStatus ReadAllForce(std::string& out);

  NOFLOGStatus ResetAll() override;
  NOFLOGStatus ResetAllForce();
  NOFLOGStatus RecoverPointers() override;
  NOFLOGStatus RecoverPointers(uint64_t write_head);

  inline bool Empty() const override { return _write_head == _min_lba; }
  inline uint64_t SpaceAvailable() const override { return _space_left; }
  bool IsValidAddress(uint64_t lba, uint64_t lba_nums);
  bool SpaceLeft(const size_t size, bool alligned = true) override;

  inline uint64_t GetWriteHead() const override { return _write_head; }
  inline uint64_t GetWriteTail() const override { return _min_lba; }
  inline uint64_t GetLbaMax() { return _max_lba; }
  inline uint64_t GetLbaMin() { return _min_lba; }
  inline uint8_t GetNumberOfReaders() const override { return 1; };

private:
  const uint64_t _block_range;
  uint64_t _space_left;
  uint64_t _write_head;
};
}

}

#endif //NOF_APPEND_LOG_H
