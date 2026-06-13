#ifndef NOFDB_FOREGROUND_EPOCH_H
#define NOFDB_FOREGROUND_EPOCH_H

#include <atomic>
#include <cstdint>

#include "port/port.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBMemtable;

class NoFDBForegroundEpoch {
 public:
  NoFDBForegroundEpoch(NoFDBMemtable* memtable, uint64_t epoch_id)
      : memtable_(memtable), epoch_id_(epoch_id) {}

  NoFDBForegroundEpoch(const NoFDBForegroundEpoch&) = delete;
  NoFDBForegroundEpoch& operator=(const NoFDBForegroundEpoch&) = delete;

  bool TryEnter() {
    in_flight_.fetch_add(1, std::memory_order_acquire);
    if (accepting_.load(std::memory_order_acquire)) {
      return true;
    }
    Leave();
    return false;
  }

  void Leave() { in_flight_.fetch_sub(1, std::memory_order_release); }

  void StopAccepting() {
    accepting_.store(false, std::memory_order_release);
  }

  void StartAccepting() {
    accepting_.store(true, std::memory_order_release);
  }

  void WaitUntilDrained() const {
    while (in_flight_.load(std::memory_order_acquire) != 0) {
      port::AsmVolatilePause();
    }
  }

  bool accepting() const { return accepting_.load(std::memory_order_acquire); }
  uint64_t in_flight() const {
    return in_flight_.load(std::memory_order_acquire);
  }
  NoFDBMemtable* memtable() const { return memtable_; }
  uint64_t epoch_id() const { return epoch_id_; }

 private:
  NoFDBMemtable* const memtable_;
  const uint64_t epoch_id_;
  std::atomic<uint64_t> in_flight_{0};
  std::atomic<bool> accepting_{true};
};

class NoFDBForegroundEpochGuard {
 public:
  NoFDBForegroundEpochGuard() = default;
  explicit NoFDBForegroundEpochGuard(NoFDBForegroundEpoch* epoch)
      : epoch_(epoch) {}

  NoFDBForegroundEpochGuard(const NoFDBForegroundEpochGuard&) = delete;
  NoFDBForegroundEpochGuard& operator=(const NoFDBForegroundEpochGuard&) =
      delete;

  NoFDBForegroundEpochGuard(NoFDBForegroundEpochGuard&& other) noexcept
      : epoch_(other.epoch_) {
    other.epoch_ = nullptr;
  }

  NoFDBForegroundEpochGuard& operator=(
      NoFDBForegroundEpochGuard&& other) noexcept {
    if (this != &other) {
      Reset();
      epoch_ = other.epoch_;
      other.epoch_ = nullptr;
    }
    return *this;
  }

  ~NoFDBForegroundEpochGuard() { Reset(); }

  void Reset() {
    if (epoch_ != nullptr) {
      epoch_->Leave();
      epoch_ = nullptr;
    }
  }

  NoFDBForegroundEpoch* get() const { return epoch_; }
  explicit operator bool() const { return epoch_ != nullptr; }

 private:
  NoFDBForegroundEpoch* epoch_ = nullptr;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_EPOCH_H
