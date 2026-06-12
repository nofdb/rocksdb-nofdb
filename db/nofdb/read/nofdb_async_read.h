#ifndef NOFDB_ASYNC_READ_H
#define NOFDB_ASYNC_READ_H

#include <array>
#include <cstddef>
#include <cstdint>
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

enum class NoFDBAsyncReadState {
  kEmpty,
  kSubmitted,
  kReadyFromMemory,
  kValueReadInFlight,
  kTableReadInFlight,
  kCompleted,
  kFailed,
};

enum class NoFDBAsyncReadSource {
  kNone,
  kHotpoint,
  kMemtable,
  kCacheValue,
  kLowerValue,
  kColdTable,
};

struct NoFDBAsyncReadStats {
  uint64_t submitted = 0;
  uint64_t completed = 0;
  uint64_t memtable_completed = 0;
  uint64_t cache_value_completed = 0;
  uint64_t lower_value_submitted = 0;
  uint64_t cold_table_submitted = 0;
  uint64_t notfound = 0;
  uint64_t failed = 0;
};

struct NoFDBAsyncLowerRead {
  NoFIOHandle handle;
  NoFSubmitCheckOp op;
  uint64_t offset = 0;
  uint32_t size = 0;
  size_t buffer_offset = 0;
  bool completed = false;
};

class NoFDBAsyncReadTicket {
 public:
  NoFDBAsyncReadTicket();
  ~NoFDBAsyncReadTicket();

  NoFDBAsyncReadTicket(const NoFDBAsyncReadTicket&) = delete;
  NoFDBAsyncReadTicket& operator=(const NoFDBAsyncReadTicket&) = delete;

  bool Valid() const { return active_; }
  bool Completed() const { return completed_; }

 private:
  friend class NoFDBImpl;

  LookupKey* lookup_key();
  const LookupKey* lookup_key() const;
  void ConstructLookupKey(const Slice& key, SequenceNumber sequence);
  void DestroyLookupKey();
  Status EnsureDmaBuffer(size_t size, size_t align);
  void ResetForSubmit();
  void ResetAfterReap();

  NoFDBAsyncReadState state_ = NoFDBAsyncReadState::kEmpty;
  NoFDBAsyncReadSource source_ = NoFDBAsyncReadSource::kNone;
  Status status_;
  ReadOptions read_options_;
  uint64_t thread_id_ = 0;
  std::string key_storage_;
  std::string* value_ = nullptr;

  std::array<NoFDBMemtable*, NoFDBConfig::lower_concurrency> mem_{};
  std::array<NoFDBMemtable*, NoFDBConfig::lower_concurrency> imm_{};
  std::vector<NoFDBMemtable*> sealed_imm_;
  NoFDBVersion* version_ = nullptr;
  bool refs_held_ = false;

  typename std::aligned_storage<sizeof(LookupKey), alignof(LookupKey)>::type
      lookup_storage_;
  bool lookup_constructed_ = false;

  NoFDBReadPlan plan_;
  size_t active_candidate_ = 0;
  uint64_t table_start_offset_ = 0;
  uint32_t table_read_size_ = 0;
  uint32_t value_offset_in_buffer_ = 0;
  uint32_t value_length_ = 0;

  std::vector<NoFDBAsyncLowerRead> lower_reads_;
  void* dma_buffer_ = nullptr;
  size_t dma_capacity_ = 0;

  bool active_ = false;
  bool completed_ = false;
  bool in_active_list_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_ASYNC_READ_H
