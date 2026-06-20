#ifndef NOFDB_WAL_MANAGER_H
#define NOFDB_WAL_MANAGER_H

#ifndef ROCKSDB_PLATFORM_POSIX
#define ROCKSDB_PLATFORM_POSIX
#endif

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/space/nof_append_log.h"
#include "db/nofdb/wal/nofdb_wal_state.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "db/nofdb/ref_counter.h"
#include "port/port.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

template <std::size_t N> // actually, N - 1 is the number of WALs
class NoFDBWALManager : public RefCounter {
 public:
  NoFDBWALManager(const NOFLOG::DeviceInfo& info, const uint64_t min_lba,
                const uint64_t max_lba, NoFClient* nof_client, uint64_t thread_num, uint8_t whoami, uint32_t version = 0, uint64_t wal_buffer_size = NoFDBConfig::blocks_foreach_wal * NoFDBConfig::wal_block_size,
                uint64_t is_degraded_service = false, uint64_t whoami_of_current_process = 0);
  // No copying or implicits
  NoFDBWALManager(const NoFDBWALManager&) = delete;
  NoFDBWALManager& operator=(const NoFDBWALManager&) = delete;
  ~NoFDBWALManager();

  bool WALAvailable();
  NoFDBWAL* GetCurrentWAL(uint64_t version);
  Status NewWAL(NoFDBWAL* before_wal, NoFDBWAL** wal, uint64_t thread_id, uint64_t version);
  Status NewThreadWAL(NoFDBWAL* before_wal, NoFDBWAL** wal,
                      uint64_t thread_id, uint64_t version);
  Status TryStartWALReclaim(NoFDBWAL** wal);
  Status CompleteWALReclaim(NoFDBWAL* wal);
  void AbortWALReclaim(NoFDBWAL* wal);
  Status ResetAllForFreshOpenDestructive();
  Status RecoverFromMetadataState(const NoFDBOwnerWALStateEntry& state,
                                  NoFDBMemtable* mem, SequenceNumber* seq);
  Status ExportOwnerWALState(uint32_t owner_id,
                             NoFDBOwnerWALStateEntry* state);
  uint64_t NextGeneration() const { return next_generation_; }

  std::vector<std::pair<std::string, const TimingCounter>> GetAdditionalWALStatistics();

  SpinLock* lock;

  uint64_t GetClientWriteBytes(){
    return this->_client_write_bytes;
  }
  uint64_t GetWalWriteBytes(){
    return this->_wal_write_bytes;
  }
  void CollectWalBytes(NoFDBWAL* wal) {
    if (wal == nullptr) {
      return;
    }
    AddClientBytes(wal->GetClientBytes());
    AddWalWriteBytes(wal->GetWalWriteBytes());
  }

 private:
  void AddClientBytes(uint64_t size){
    _client_write_bytes = _client_write_bytes + size;
  }
  void AddWalWriteBytes(uint64_t size){
    _wal_write_bytes = _wal_write_bytes + size;
  }
  std::array<NoFDBWAL*, N> wals_;
  size_t wal_head_;
  size_t wal_tail_;
  NoFDBWAL* current_wal_;
  NoFDBWAL* reset_in_progress_;
  uint8_t _whoami;
  uint64_t _is_degraded_service;
  uint64_t _whoami_of_current_process;
  uint64_t _client_write_bytes;
  uint64_t _wal_write_bytes;
  uint64_t next_generation_;
};

}  // namespace ROCKSDB_NAMESPACE

#include "db/nofdb/wal/nofdb_wal_manager.ipp"

#endif // NOFDB_WAL_MANAGER_H
