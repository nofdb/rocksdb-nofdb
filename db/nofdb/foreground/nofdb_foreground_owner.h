#ifndef NOFDB_FOREGROUND_OWNER_H
#define NOFDB_FOREGROUND_OWNER_H

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

#include "db/nofdb/foreground/nofdb_foreground_epoch.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/read/nofdb_read_kv_cache.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBMemtable;
class NoFDBWAL;

using NoFDBDefaultWALManager = NoFDBWALManager<NoFDBConfig::wal_count>;

class NoFDBProtectedWALRefs {
 public:
  NoFDBProtectedWALRefs() = default;
  ~NoFDBProtectedWALRefs();

  NoFDBProtectedWALRefs(const NoFDBProtectedWALRefs&) = delete;
  NoFDBProtectedWALRefs& operator=(const NoFDBProtectedWALRefs&) = delete;

  NoFDBProtectedWALRefs(NoFDBProtectedWALRefs&& other) noexcept;
  NoFDBProtectedWALRefs& operator=(NoFDBProtectedWALRefs&& other) noexcept;

  Status Add(NoFDBWAL* wal);
  void ReleaseAll();
  uint32_t size() const { return count_; }
  bool empty() const { return count_ == 0; }

 private:
  static constexpr uint32_t kCapacity =
      NoFDBConfig::foreground_max_wal_epochs_per_memtable + 2;

  void MoveFrom(NoFDBProtectedWALRefs&& other);

  std::array<NoFDBWAL*, kCapacity> refs_{};
  uint32_t count_ = 0;
};

struct NoFDBSealedMemtableEpoch {
  NoFDBSealedMemtableEpoch() = default;
  ~NoFDBSealedMemtableEpoch();

  NoFDBSealedMemtableEpoch(const NoFDBSealedMemtableEpoch&) = delete;
  NoFDBSealedMemtableEpoch& operator=(const NoFDBSealedMemtableEpoch&) =
      delete;

  NoFDBSealedMemtableEpoch(NoFDBSealedMemtableEpoch&& other) noexcept;
  NoFDBSealedMemtableEpoch& operator=(
      NoFDBSealedMemtableEpoch&& other) noexcept;

  void ResetAfterRelease();

  uint32_t owner_id = 0;
  uint8_t storage_stripe = 0;
  NoFDBMemtable* memtable = nullptr;
  NoFDBProtectedWALRefs protected_wals;
  std::unique_ptr<NoFDBForegroundEpoch> epoch_state;
  uint64_t mem_epoch_id = 0;
};

class NoFDBSealedEpochRing {
 public:
  bool empty() const;
  bool full() const;
  uint32_t size() const;

  Status ProducerPush(NoFDBSealedMemtableEpoch&& epoch);
  NoFDBSealedMemtableEpoch* ConsumerFront();
  const NoFDBSealedMemtableEpoch* ConsumerFront() const;
  NoFDBSealedMemtableEpoch* ConsumerPeek(uint32_t offset);
  const NoFDBSealedMemtableEpoch* ConsumerPeek(uint32_t offset) const;
  void RefMemtables(std::vector<NoFDBMemtable*>* memtables) const;
  void ConsumerPopFrontAfterCommit();
  void ReleaseAll();

 private:
  static constexpr uint32_t kCapacity =
      NoFDBConfig::foreground_max_immutable_memtable_epochs + 1;

  uint32_t Next(uint32_t pos) const { return (pos + 1) % kCapacity; }

  std::array<NoFDBSealedMemtableEpoch,
             kCapacity>
      entries_;
  std::atomic<uint32_t> head_{0};
  std::atomic<uint32_t> tail_{0};
};

struct NoFDBForegroundMemEpoch {
  uint32_t owner_id = 0;
  uint8_t storage_stripe = 0;
  uint64_t mem_epoch_id = 1;
  uint64_t wal_epoch_count = 1;
  NoFDBMemtable* memtable = nullptr;
  std::unique_ptr<NoFDBForegroundEpoch> epoch_owner;
  std::atomic<NoFDBForegroundEpoch*> published_epoch{nullptr};
  NoFDBProtectedWALRefs protected_wals;
};

struct NoFDBForegroundOwnerState {
  explicit NoFDBForegroundOwnerState(uint32_t id = 0) : owner_id(id) {}

  NoFDBForegroundOwnerState(const NoFDBForegroundOwnerState&) = delete;
  NoFDBForegroundOwnerState& operator=(const NoFDBForegroundOwnerState&) =
      delete;

  uint32_t owner_id = 0;
  uint8_t storage_stripe = 0;

  NoFDBForegroundMemEpoch active;
  NoFDBSealedEpochRing sealed_epochs;

  NoFDBDefaultWALManager* wal_manager = nullptr;
  NoFDBWAL* active_wal = nullptr;
  std::atomic<NoFDBWAL*> published_wal{nullptr};
  std::unique_ptr<ReadKVCache> read_kv_cache;

  uint64_t next_mem_epoch_id = 2;
  uint64_t next_wal_epoch_id = 2;
  uint64_t next_sequence = 0;
  uint64_t sequence_limit = 0;
  std::atomic<uint64_t> applied_sequence{0};
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_OWNER_H
