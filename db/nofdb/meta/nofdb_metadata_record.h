#ifndef NOFDB_METADATA_RECORD_H
#define NOFDB_METADATA_RECORD_H

#include <cstdint>
#include <string>
#include <vector>

#include "db/nofdb/wal/nofdb_wal_state.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_metadata {

constexpr uint32_t kCurrentPointerMagic = 0x3150434d;    // MCP1.
constexpr uint32_t kCheckpointRecordMagic = 0x31504343;  // CCP1.
constexpr uint32_t kDeltaRecordMagic = 0x314c444d;       // MDL1.

constexpr uint32_t kCurrentPointerHeaderSize = 4 + 9 * 8 + 4;
constexpr uint32_t kCheckpointHeaderSize = 4 + 8 + 8 + 8 + 4 + 8 + 4;
constexpr uint32_t kDeltaHeaderSize = 4 + 8 + 8 + 4 + 8 + 4;
constexpr uint32_t kSectionHeaderSize = 2 + 8;
constexpr uint32_t kAllocatorStateHeaderSize = 8 + 8;
constexpr uint32_t kAllocatorDeltaOpSize = 1 + 8 + 8;
constexpr uint32_t kOwnerWALStateFixedSize =
    4 + 4 + 8 + 8 + 8 + 4 + 8 + 4 + 8 + 4;
constexpr uint32_t kOwnerWALEpochStateSize = 8 * 6;

enum class NoFDBMetadataSectionType : uint16_t {
  kVersionState = 1,
  kSSTableMetadata = 2,
  kAllocatorState = 3,
  kAllocatorDelta = 4,
  kCompactionState = 5,
  kOwnerWALState = 6,
};

enum class NoFDBSSTablePersistentState : uint8_t {
  kLive = 1,
  kDeleted = 2,
  kPendingReclaim = 3,
  kFree = 4,
};

enum class NoFDBAllocatorDeltaOpType : uint8_t {
  kAlloc = 1,
  kFree = 2,
  kReserve = 3,
};

struct NoFDBCurrentPointerRecord {
  uint32_t pointer_magic = kCurrentPointerMagic;
  uint64_t metadata_epoch = 0;
  uint64_t checkpoint_epoch = 0;
  uint64_t checkpoint_start_lba = 0;
  uint64_t checkpoint_lba_count = 0;
  uint64_t delta_start_lba = 0;
  uint64_t delta_lba_count = 0;
  uint64_t metadata_log_head_lba = 0;
  uint64_t metadata_log_tail_lba = 0;
  uint64_t owner_state_epoch = 0;
  uint32_t crc = 0;
};

struct NoFDBMetadataCheckpointHeader {
  uint32_t checkpoint_magic = kCheckpointRecordMagic;
  uint64_t metadata_epoch = 0;
  uint64_t last_sequence = 0;
  uint64_t next_sstable_id = 0;
  uint32_t section_count = 0;
  uint64_t body_length = 0;
  uint32_t crc = 0;
};

struct NoFDBMetadataDeltaHeader {
  uint32_t delta_magic = kDeltaRecordMagic;
  uint64_t previous_epoch = 0;
  uint64_t metadata_epoch = 0;
  uint32_t section_count = 0;
  uint64_t body_length = 0;
  uint32_t crc = 0;
};

struct NoFDBMetadataSectionHeader {
  NoFDBMetadataSectionType section_type =
      NoFDBMetadataSectionType::kVersionState;
  uint64_t section_length = 0;
};

struct NoFDBSSTableMetadataEntryView {
  uint64_t sstable_id = 0;
  NoFDBSSTablePersistentState state = NoFDBSSTablePersistentState::kLive;
  uint8_t level = 0;
  uint8_t l0_stream = 0;
  uint64_t l0_epoch = 0;
  uint64_t lba_start = 0;
  uint64_t lba_blocks = 0;
  uint64_t used_blocks = 0;
  Slice smallest;
  Slice largest;
};

struct NoFDBAllocatorStateHeader {
  uint64_t slot_count = 0;
  uint64_t slot_bitmap_bytes = 0;
};

struct NoFDBAllocatorDeltaOp {
  NoFDBAllocatorDeltaOpType op_type = NoFDBAllocatorDeltaOpType::kAlloc;
  uint64_t slot_start = 0;
  uint64_t slot_count = 0;
};

struct NoFDBOwnerWALStateFixedEntry {
  uint32_t owner_id = 0;
  uint32_t active_segment_id = 0;
  uint64_t active_generation = 0;
  uint64_t append_lba_offset = 0;
  uint64_t next_record_index = 1;
  uint32_t replay_start_segment_id = 0;
  uint64_t replay_start_generation = 0;
  uint32_t reclaim_segment_id = 0;
  uint64_t reclaim_generation = 0;
  uint32_t sealed_epoch_count = 0;
};

struct NoFDBOwnerWALEpochStateEntry {
  uint64_t memtable_epoch = 0;
  uint64_t wal_generation = 0;
  uint64_t first_record_index = 0;
  uint64_t last_record_index = 0;
  uint64_t start_lba_offset = 0;
  uint64_t end_lba_offset = 0;
};

struct NoFDBMetadataRecoveredState {
  NoFDBCurrentPointerRecord pointer;
  std::string checkpoint_record;
  std::vector<std::string> delta_records;
  NoFDBWALRecoveredState wal_state;
};

bool IsKnownMetadataSectionType(uint16_t type);
bool IsKnownSSTablePersistentState(uint8_t state);
bool IsKnownAllocatorDeltaOpType(uint8_t op_type);

}  // namespace nofdb_metadata
}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_METADATA_RECORD_H
