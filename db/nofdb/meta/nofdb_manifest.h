#ifndef NOFDB_MANIFEST_H
#define NOFDB_MANIFEST_H

#include <array>
#include <cstdint>
#include <string>

#include "db/nofdb/meta/nofdb_metadata_record.h"
#include "db/nofdb/space/nof_circle_log.h"
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/ref_counter.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

class NoFClient;

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundIO;
class NoFDBBackgroundIOHandle;
class NoFDBRecoveryIO;

enum class NoFDBManifestAsyncCommitKind : uint8_t {
  kNone = 0,
  kMetadataRecord,
  kCurrentPointer,
};

enum class NoFDBManifestAsyncCommitState : uint8_t {
  kFree = 0,
  kSubmitted,
  kDone,
  kFailed,
};

struct NoFDBManifestAsyncCommitContext {
  NoFDBManifestAsyncCommitKind kind = NoFDBManifestAsyncCommitKind::kNone;
  NoFDBManifestAsyncCommitState state = NoFDBManifestAsyncCommitState::kFree;
  NOFLOG::NOFCircleLogAsyncAppendPlan append_plan;
  NoFDBBackgroundIOHandle* io_handle = nullptr;
  uint32_t next_segment = 0;
  uint64_t record_start_lba = 0;
  uint64_t record_lba_count = 0;
  uint32_t current_pointer_slot = 0;
  nofdb_metadata::NoFDBCurrentPointerRecord current_pointer;
  Status status;

  void Reset();
};

class NoFDBManifest : public RefCounter {
 public:
  NoFDBManifest(const NOFLOG::DeviceInfo& info, uint64_t min_lba,
                uint64_t max_lba, NoFClient* nof_client);
  ~NoFDBManifest();

  Status StartAsyncAppendMetadataRecord(
      const Slice& aligned_record, NoFDBBackgroundIO* io,
      NoFDBManifestAsyncCommitContext* ctx);
  Status StartAsyncPublishCurrentPointer(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
      NoFDBBackgroundIO* io, NoFDBManifestAsyncCommitContext* ctx);
  Status PollAsyncCommit(NoFDBBackgroundIO* io,
                         NoFDBManifestAsyncCommitContext* ctx, bool* done);

  Status BuildNextPointerForDelta(
      uint64_t metadata_epoch, uint64_t record_start_lba,
      uint64_t record_lba_count,
      nofdb_metadata::NoFDBCurrentPointerRecord* pointer) const;
  Status BuildNextPointerForCheckpoint(
      uint64_t metadata_epoch, uint64_t checkpoint_start_lba,
      uint64_t checkpoint_lba_count,
      nofdb_metadata::NoFDBCurrentPointerRecord* pointer) const;

  Status RecoverPublishedMetadata(
      nofdb_metadata::NoFDBMetadataRecoveredState* state);
  Status WriteInitialCheckpointForFreshOpen(
      const Slice& aligned_checkpoint_record);

  Status Reset();

  uint64_t metadata_epoch() const {
    return current_pointer_.metadata_epoch;
  }
  const nofdb_metadata::NoFDBCurrentPointerRecord& current_pointer() const {
    return current_pointer_;
  }

 private:
  struct MetadataRingRange {
    uint64_t start_lba = 0;
    uint64_t lba_count = 0;
  };

  uint64_t CurrentPointerSlotLBA(uint32_t slot) const;
  Status SubmitAsyncMetadataSegment(NoFDBBackgroundIO* io,
                                    NoFDBManifestAsyncCommitContext* ctx);
  Status FinishAsyncCommit(NoFDBManifestAsyncCommitContext* ctx);
  Status RefreshRingTailForProtectedPointers();
  Status ValidatePointerRangeInMetadataLog(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer) const;
  bool PointerCheckpointRange(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
      MetadataRingRange* range) const;
  bool PointerDeltaRange(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
      MetadataRingRange* range) const;
  uint64_t RingDistanceToHead(uint64_t lba) const;
  void ClearPointerSlots();
  void MarkPointerSlotValid(
      uint32_t slot,
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer);
  Status ReadCurrentPointerSlot(NoFDBRecoveryIO* reader,
                                uint32_t slot, void* buffer);
  Status ReadMetadataRange(uint64_t start_lba, uint64_t lba_count,
                           std::string* out);
  Status ValidateMetadataChain(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
      nofdb_metadata::NoFDBMetadataRecoveredState* state);
  Status WriteReplicatedRangeForFreshOpen(uint64_t byte_offset, void* buffer,
                                          uint64_t size);
  Status WriteCurrentPointerForFreshOpen(
      const nofdb_metadata::NoFDBCurrentPointerRecord& pointer,
      uint32_t slot);

  uint64_t _metadata_log_min_lba;
  uint64_t _metadata_log_max_lba;
  NoFClient* _nof_client;
  NOFLOG::NOFCircleLog _log;
  const uint64_t _min_lba;
  const uint64_t _max_lba;
  const uint64_t _lba_size;
  int active_current_slot_ = -1;
  nofdb_metadata::NoFDBCurrentPointerRecord current_pointer_;
  std::array<nofdb_metadata::NoFDBCurrentPointerRecord, 2> pointer_slots_;
  std::array<bool, 2> pointer_slot_valid_{};
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_MANIFEST_H
