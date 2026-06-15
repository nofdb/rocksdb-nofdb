#ifndef NOFDB_WAL_STATE_H
#define NOFDB_WAL_STATE_H

#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBOwnerWALEpochState {
  uint64_t memtable_epoch = 0;
  uint64_t wal_generation = 0;
  uint64_t first_record_index = 0;
  uint64_t last_record_index = 0;
  uint64_t start_lba_offset = 0;
  uint64_t end_lba_offset = 0;
};

struct NoFDBOwnerWALStateEntry {
  uint32_t owner_id = 0;
  uint32_t active_segment_id = 0;
  uint64_t active_generation = 0;
  uint64_t append_lba_offset = 0;
  uint64_t next_record_index = 1;
  uint32_t replay_start_segment_id = 0;
  uint64_t replay_start_generation = 0;
  uint32_t reclaim_segment_id = 0;
  uint64_t reclaim_generation = 0;
  std::vector<NoFDBOwnerWALEpochState> sealed_epochs;
};

struct NoFDBWALRecoveredState {
  uint64_t owner_state_epoch = 0;
  std::vector<NoFDBOwnerWALStateEntry> owners;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_STATE_H
