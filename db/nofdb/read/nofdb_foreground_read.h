#ifndef NOFDB_FOREGROUND_READ_H
#define NOFDB_FOREGROUND_READ_H

#include <cstddef>
#include <cstdint>
#include <array>
#include <type_traits>
#include <vector>

#include "db/lookup_key.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBImpl;
class NoFDBVersion;

enum class NoFDBForegroundReadState {
  kEmpty,
  kSubmitted,
  kReadyFromMemory,
  kValueReadInFlight,
  kCompleted,
  kFailed,
};

enum class NoFDBForegroundReadSource {
  kNone,
  kReadKVCache,
  kMemtable,
  kDeletedIndexEntry,
  kValueIO,
};

struct NoFDBForegroundReadTrace {
  bool enabled = false;
  NoFDBForegroundReadSource source = NoFDBForegroundReadSource::kNone;
  uint64_t read_kv_cache_lookup_us = 0;
  uint64_t capture_refs_us = 0;
  uint64_t memtable_lookup_us = 0;
  uint64_t read_plan_build_us = 0;
  uint64_t value_io_prepare_submit_us = 0;
  uint64_t value_io_wait_us = 0;
  uint64_t value_io_poll_count = 0;
  uint64_t value_io_submit_to_first_poll_us = 0;
  uint64_t value_io_last_poll_to_complete_us = 0;
  uint64_t value_io_bytes = 0;
  uint32_t value_io_subop_count = 0;
  uint32_t value_io_subop_completed_count = 0;
  uint64_t value_io_subop_io_us = 0;
  uint64_t value_io_subop_to_owner_poll_us = 0;
  uint64_t decode_copy_us = 0;
  uint64_t foreground_total_us = 0;
  uint64_t queued_complete_delay_us = 0;

  void Reset() { *this = NoFDBForegroundReadTrace(); }
};

enum class NoFDBForegroundReadLatencyStage : uint8_t {
  kQueuedWait = 0,
  kSubmitForegroundTotal,
  kReadKVCacheLookup,
  kCaptureRefs,
  kMemtableLookup,
  kReadPlanBuild,
  kValueIOPrepareSubmit,
  kValueIOWait,
  kDecodeCopy,
  kForegroundInternalTotal,
  kForegroundCompleteToQueuedComplete,
  kQueuedInternalTotal,
  kCount,
};

constexpr size_t kNoFDBForegroundReadLatencyStageCount =
    static_cast<size_t>(NoFDBForegroundReadLatencyStage::kCount);

const char* NoFDBForegroundReadLatencyStageName(
    NoFDBForegroundReadLatencyStage stage);
uint64_t NoFDBForegroundReadTraceNowNs();
uint64_t NoFDBForegroundReadTraceDeltaUs(uint64_t start_ns, uint64_t end_ns);

struct NoFDBLatencyAggregate {
  uint64_t count = 0;
  uint64_t total_ns = 0;
  uint64_t max_ns = 0;
};

struct NoFDBForegroundReadStats {
  uint64_t submitted = 0;
  uint64_t completed = 0;
  uint64_t read_kv_cache_completed = 0;
  uint64_t memtable_completed = 0;
  uint64_t deleted_index_entry_completed = 0;
  uint64_t value_io_submitted = 0;
  uint64_t notfound = 0;
  uint64_t failed = 0;
  uint64_t read_kv_cache_lookup = 0;
  uint64_t read_kv_cache_hit = 0;
  uint64_t read_kv_cache_miss = 0;
  uint64_t read_kv_cache_read_insert = 0;
  uint64_t read_kv_cache_put_update_hit = 0;
  uint64_t read_kv_cache_put_update_miss_noop = 0;
  uint64_t read_kv_cache_recent_write_insert = 0;
  uint64_t read_kv_cache_recent_write_hit = 0;
  uint64_t read_kv_cache_recent_write_promote = 0;
  uint64_t read_kv_cache_put_stale_ignored = 0;
  uint64_t read_kv_cache_invalidate = 0;
  uint64_t read_kv_cache_evict = 0;
  uint64_t read_kv_cache_read_partition_evict = 0;
  uint64_t read_kv_cache_recent_write_partition_evict = 0;
  uint64_t read_kv_cache_entries = 0;
  uint64_t read_kv_cache_read_partition_entries = 0;
  uint64_t read_kv_cache_recent_write_partition_entries = 0;
  std::array<NoFDBLatencyAggregate,
             kNoFDBForegroundReadLatencyStageCount>
      latency;
};

struct NoFDBForegroundReadIO {
  NoFIOHandle handle;
  NoFSubmitCheckOp op;
  uint64_t offset = 0;
  uint32_t size = 0;
  size_t buffer_offset = 0;
  bool completed = false;
};

class NoFDBForegroundReadTicket {
 public:
  NoFDBForegroundReadTicket();
  ~NoFDBForegroundReadTicket();

  NoFDBForegroundReadTicket(const NoFDBForegroundReadTicket&) = delete;
  NoFDBForegroundReadTicket& operator=(const NoFDBForegroundReadTicket&) = delete;

  bool Valid() const { return active_; }
  bool Completed() const { return completed_; }
  void SetTraceEnabled(bool enabled);
  bool TraceEnabled() const { return trace_.enabled; }
  const NoFDBForegroundReadTrace& trace() const { return trace_; }
  NoFDBForegroundReadTrace* mutable_trace() { return &trace_; }

 private:
  friend class NoFDBImpl;

  LookupKey* lookup_key();
  const LookupKey* lookup_key() const;
  void ConstructLookupKey(const Slice& key, SequenceNumber sequence);
  void DestroyLookupKey();
  Status EnsureDmaBuffer(size_t size, size_t align);
  void ResetForSubmit();
  void ResetAfterReap();

  NoFDBForegroundReadState state_ = NoFDBForegroundReadState::kEmpty;
  NoFDBForegroundReadSource source_ = NoFDBForegroundReadSource::kNone;
  Status status_;
  ReadOptions read_options_;
  uint64_t thread_id_ = 0;
  std::string key_storage_;
  std::string* value_ = nullptr;
  bool read_kv_cache_checked_ = false;
  bool read_kv_cache_missed_ = false;
  uint64_t read_kv_cache_owner_sequence_ = 0;
  SequenceNumber read_sequence_ = 0;

  std::vector<NoFDBMemtable*> memtables_;
  NoFDBVersion* version_ = nullptr;
  bool refs_held_ = false;

  typename std::aligned_storage<sizeof(LookupKey), alignof(LookupKey)>::type
      lookup_storage_;
  bool lookup_constructed_ = false;

  NoFDBReadPlan plan_;
  size_t active_candidate_ = 0;
  uint32_t value_offset_in_buffer_ = 0;
  uint32_t value_length_ = 0;

  std::vector<NoFDBForegroundReadIO> read_ios_;
  void* dma_buffer_ = nullptr;
  size_t dma_capacity_ = 0;

  bool active_ = false;
  bool completed_ = false;
  bool in_active_list_ = false;
  uint64_t monitor_internal_begin_ns_ = 0;
  uint64_t monitor_value_io_submit_ns_ = 0;
  uint64_t monitor_value_io_first_poll_ns_ = 0;
  uint64_t monitor_value_io_last_poll_ns_ = 0;
  uint64_t monitor_value_io_poll_count_ = 0;
  uint64_t monitor_completed_ns_ = 0;
  bool trace_requested_ = false;
  NoFDBForegroundReadTrace trace_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_READ_H
