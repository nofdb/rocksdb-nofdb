#ifndef NOFDB_COMPACTION_STREAM_INPUT_H
#define NOFDB_COMPACTION_STREAM_INPUT_H

#include <cstdint>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/table/nofdb_sstable_stream_decoder.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBCompactionStreamInputStatus : uint8_t {
  kIdle = 0,
  kNeedInput,
  kReady,
  kExhausted,
  kFailed,
};

class NoFDBCompactionStreamInput {
 public:
  NoFDBCompactionStreamInput() = default;
  NoFDBCompactionStreamInput(const NoFDBCompactionStreamInput&) = delete;
  NoFDBCompactionStreamInput& operator=(
      const NoFDBCompactionStreamInput&) = delete;
  ~NoFDBCompactionStreamInput() = default;

  Status Prepare(uint8_t level, const SSMetaData* meta, uint64_t lba_size,
                 uint64_t stream_window_bytes, uint64_t spill_bytes);
  Status Start(NoFDBBackgroundIO* io);
  Status Advance(NoFDBBackgroundIO* io);
  Status Next(NoFDBBackgroundIO* io);
  Status Reset(NoFDBBackgroundIO* io);

  NoFDBCompactionStreamInputStatus status() const;
  bool ready() const { return phase_ == Phase::kReady; }
  bool exhausted() const { return phase_ == Phase::kExhausted; }
  bool failed() const { return phase_ == Phase::kFailed; }
  Slice key() const { return current_.key; }
  Slice value() const { return current_.value; }
  const NoFDBSSTableStreamEntry& current() const { return current_; }
  const SSMetaData* meta() const { return meta_; }
  uint8_t level() const { return level_; }
  const Status& error() const { return error_; }

 private:
  enum class Phase : uint8_t {
    kIdle = 0,
    kFooterSubmitted,
    kNeedWindow,
    kWindowSubmitted,
    kDecoding,
    kReady,
    kExhausted,
    kFailed,
  };

  Status SubmitFooterRead(NoFDBBackgroundIO* io);
  Status CompleteFooterRead(NoFDBBackgroundIO* io, bool* completed);
  Status SubmitPrefetchWindow(NoFDBBackgroundIO* io);
  Status CompletePrefetchWindow(NoFDBBackgroundIO* io, bool* completed);
  Status ActivatePrefetchWindow(NoFDBBackgroundIO* io);
  Status DecodeUntilBlocked(NoFDBBackgroundIO* io);
  Status ReleaseHandle(NoFDBBackgroundIO* io, NoFDBBackgroundIOHandle** handle,
                       bool* in_flight);
  uint32_t ComputeWindowReadLength(uint64_t body_offset,
                                   uint64_t* valid_body_bytes) const;
  uint64_t AlignUp(uint64_t value) const;
  void Fail(const Status& s);

  Phase phase_ = Phase::kIdle;
  uint8_t level_ = 0;
  const SSMetaData* meta_ = nullptr;
  uint64_t lba_size_ = 0;
  uint64_t table_base_byte_ = 0;
  uint64_t table_aligned_bytes_ = 0;
  uint64_t stream_window_bytes_ = 0;
  uint64_t spill_bytes_ = 0;

  NoFDBBackgroundIOHandle* footer_handle_ = nullptr;
  bool footer_in_flight_ = false;
  NoFDBBackgroundIOHandle* active_handle_ = nullptr;
  NoFDBBackgroundIOHandle* prefetch_handle_ = nullptr;
  bool prefetch_in_flight_ = false;
  uint64_t active_body_offset_ = 0;
  uint64_t active_valid_body_bytes_ = 0;
  uint64_t prefetch_body_offset_ = 0;
  uint64_t prefetch_valid_body_bytes_ = 0;
  uint64_t next_window_to_submit_ = 0;

  NoFDBSSTableFooter footer_;
  NoFDBSSTableStreamDecoder decoder_;
  NoFDBSSTableStreamEntry current_;
  Status error_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_COMPACTION_STREAM_INPUT_H
