#include "db/nofdb/foreground/nofdb_foreground_owner.h"

#include <utility>

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_wal.h"

namespace ROCKSDB_NAMESPACE {

NoFDBProtectedWALRefs::~NoFDBProtectedWALRefs() { ReleaseAll(); }

NoFDBProtectedWALRefs::NoFDBProtectedWALRefs(
    NoFDBProtectedWALRefs&& other) noexcept {
  MoveFrom(std::move(other));
}

NoFDBProtectedWALRefs& NoFDBProtectedWALRefs::operator=(
    NoFDBProtectedWALRefs&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    MoveFrom(std::move(other));
  }
  return *this;
}

void NoFDBProtectedWALRefs::MoveFrom(NoFDBProtectedWALRefs&& other) {
  count_ = other.count_;
  for (uint32_t i = 0; i < count_; ++i) {
    refs_[i] = other.refs_[i];
    other.refs_[i] = nullptr;
  }
  other.count_ = 0;
}

Status NoFDBProtectedWALRefs::Add(NoFDBWAL* wal) {
  if (wal == nullptr) {
    return Status::OK();
  }
  for (uint32_t i = 0; i < count_; ++i) {
    if (refs_[i] == wal) {
      return Status::OK();
    }
  }
  if (count_ == refs_.size()) {
    return Status::Busy("NoFDB protected WAL ref capacity is exhausted");
  }
  wal->Ref();
  refs_[count_++] = wal;
  return Status::OK();
}

void NoFDBProtectedWALRefs::ReleaseAll() {
  for (uint32_t i = 0; i < count_; ++i) {
    if (refs_[i] != nullptr) {
      refs_[i]->Unref();
      refs_[i] = nullptr;
    }
  }
  count_ = 0;
}

NoFDBSealedMemtableEpoch::~NoFDBSealedMemtableEpoch() {
  ResetAfterRelease();
}

NoFDBSealedMemtableEpoch::NoFDBSealedMemtableEpoch(
    NoFDBSealedMemtableEpoch&& other) noexcept
    : owner_id(other.owner_id),
      storage_stripe(other.storage_stripe),
      memtable(other.memtable),
      protected_wals(std::move(other.protected_wals)),
      epoch_state(std::move(other.epoch_state)),
      mem_epoch_id(other.mem_epoch_id) {
  other.memtable = nullptr;
  other.mem_epoch_id = 0;
}

NoFDBSealedMemtableEpoch& NoFDBSealedMemtableEpoch::operator=(
    NoFDBSealedMemtableEpoch&& other) noexcept {
  if (this != &other) {
    ResetAfterRelease();
    owner_id = other.owner_id;
    storage_stripe = other.storage_stripe;
    memtable = other.memtable;
    protected_wals = std::move(other.protected_wals);
    epoch_state = std::move(other.epoch_state);
    mem_epoch_id = other.mem_epoch_id;
    other.memtable = nullptr;
    other.mem_epoch_id = 0;
  }
  return *this;
}

void NoFDBSealedMemtableEpoch::ResetAfterRelease() {
  if (memtable != nullptr) {
    memtable->Unref();
    memtable = nullptr;
  }
  protected_wals.ReleaseAll();
  epoch_state.reset();
  mem_epoch_id = 0;
}

bool NoFDBSealedEpochRing::empty() const {
  return head_.load(std::memory_order_acquire) ==
         tail_.load(std::memory_order_acquire);
}

bool NoFDBSealedEpochRing::full() const {
  const uint32_t tail = tail_.load(std::memory_order_relaxed);
  const uint32_t next_tail = Next(tail);
  return next_tail == head_.load(std::memory_order_acquire);
}

uint32_t NoFDBSealedEpochRing::size() const {
  const uint32_t head = head_.load(std::memory_order_acquire);
  const uint32_t tail = tail_.load(std::memory_order_acquire);
  return tail >= head ? tail - head : kCapacity - head + tail;
}

Status NoFDBSealedEpochRing::ProducerPush(NoFDBSealedMemtableEpoch&& epoch) {
  if (full()) {
    return Status::Busy("NoFDB sealed MemTable owner queue is full");
  }
  const uint32_t tail = tail_.load(std::memory_order_relaxed);
  entries_[tail] = std::move(epoch);
  tail_.store(Next(tail), std::memory_order_release);
  return Status::OK();
}

NoFDBSealedMemtableEpoch* NoFDBSealedEpochRing::ConsumerFront() {
  return ConsumerPeek(0);
}

const NoFDBSealedMemtableEpoch* NoFDBSealedEpochRing::ConsumerFront() const {
  return ConsumerPeek(0);
}

NoFDBSealedMemtableEpoch* NoFDBSealedEpochRing::ConsumerPeek(
    uint32_t offset) {
  const uint32_t head = head_.load(std::memory_order_acquire);
  const uint32_t tail = tail_.load(std::memory_order_acquire);
  const uint32_t depth = tail >= head ? tail - head : kCapacity - head + tail;
  if (offset >= depth) {
    return nullptr;
  }
  return &entries_[(head + offset) % kCapacity];
}

const NoFDBSealedMemtableEpoch* NoFDBSealedEpochRing::ConsumerPeek(
    uint32_t offset) const {
  const uint32_t head = head_.load(std::memory_order_acquire);
  const uint32_t tail = tail_.load(std::memory_order_acquire);
  const uint32_t depth = tail >= head ? tail - head : kCapacity - head + tail;
  if (offset >= depth) {
    return nullptr;
  }
  return &entries_[(head + offset) % kCapacity];
}

void NoFDBSealedEpochRing::RefMemtables(
    std::vector<NoFDBMemtable*>* memtables) const {
  if (memtables == nullptr) {
    return;
  }
  uint32_t pos = head_.load(std::memory_order_acquire);
  const uint32_t tail = tail_.load(std::memory_order_acquire);
  while (pos != tail) {
    NoFDBMemtable* memtable = entries_[pos].memtable;
    if (memtable != nullptr) {
      memtable->Ref();
      memtables->push_back(memtable);
    }
    pos = Next(pos);
  }
}

void NoFDBSealedEpochRing::ConsumerPopFrontAfterCommit() {
  if (empty()) {
    return;
  }
  const uint32_t head = head_.load(std::memory_order_relaxed);
  entries_[head].ResetAfterRelease();
  head_.store(Next(head), std::memory_order_release);
}

void NoFDBSealedEpochRing::ReleaseAll() {
  while (!empty()) {
    ConsumerPopFrontAfterCommit();
  }
}

}  // namespace ROCKSDB_NAMESPACE
