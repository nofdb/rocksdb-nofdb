#ifndef NOFDB_FOREGROUND_QUEUE_H
#define NOFDB_FOREGROUND_QUEUE_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

template <typename T, size_t Capacity>
class NoFDBBoundedMPMCQueue {
 public:
  NoFDBBoundedMPMCQueue() {
    static_assert(Capacity >= 2, "queue capacity must be at least two");
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "queue capacity must be a power of two");
    for (size_t i = 0; i < Capacity; ++i) {
      cells_[i].sequence.store(i, std::memory_order_relaxed);
    }
    enqueue_pos_.store(0, std::memory_order_relaxed);
    dequeue_pos_.store(0, std::memory_order_relaxed);
  }

  NoFDBBoundedMPMCQueue(const NoFDBBoundedMPMCQueue&) = delete;
  NoFDBBoundedMPMCQueue& operator=(const NoFDBBoundedMPMCQueue&) = delete;

  bool Enqueue(const T& data) {
    Cell* cell = nullptr;
    size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
    for (;;) {
      cell = &cells_[pos & kMask];
      const size_t seq = cell->sequence.load(std::memory_order_acquire);
      const intptr_t diff = static_cast<intptr_t>(seq) -
                            static_cast<intptr_t>(pos);
      if (diff == 0) {
        if (enqueue_pos_.compare_exchange_weak(
                pos, pos + 1, std::memory_order_relaxed,
                std::memory_order_relaxed)) {
          break;
        }
      } else if (diff < 0) {
        return false;
      } else {
        pos = enqueue_pos_.load(std::memory_order_relaxed);
      }
    }
    cell->data = data;
    cell->sequence.store(pos + 1, std::memory_order_release);
    return true;
  }

  bool Dequeue(T* data) {
    if (data == nullptr) {
      return false;
    }
    Cell* cell = nullptr;
    size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
    for (;;) {
      cell = &cells_[pos & kMask];
      const size_t seq = cell->sequence.load(std::memory_order_acquire);
      const intptr_t diff = static_cast<intptr_t>(seq) -
                            static_cast<intptr_t>(pos + 1);
      if (diff == 0) {
        if (dequeue_pos_.compare_exchange_weak(
                pos, pos + 1, std::memory_order_relaxed,
                std::memory_order_relaxed)) {
          break;
        }
      } else if (diff < 0) {
        return false;
      } else {
        pos = dequeue_pos_.load(std::memory_order_relaxed);
      }
    }
    *data = cell->data;
    cell->sequence.store(pos + Capacity, std::memory_order_release);
    return true;
  }

 private:
  static constexpr size_t kMask = Capacity - 1;

  struct alignas(64) Cell {
    std::atomic<size_t> sequence;
    T data{};
  };

  std::array<Cell, Capacity> cells_;
  alignas(64) std::atomic<size_t> enqueue_pos_;
  alignas(64) std::atomic<size_t> dequeue_pos_;
};

inline void NoFDBForegroundCpuRelax() {
  port::AsmVolatilePause();
}

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_FOREGROUND_QUEUE_H
