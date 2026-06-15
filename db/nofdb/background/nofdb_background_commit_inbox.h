#ifndef NOFDB_BACKGROUND_COMMIT_INBOX_H
#define NOFDB_BACKGROUND_COMMIT_INBOX_H

#include <atomic>
#include <cstdint>
#include <vector>

#include "db/nofdb/background/nofdb_background_task.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundCommitInbox {
 public:
  NoFDBBackgroundCommitInbox() = default;
  NoFDBBackgroundCommitInbox(const NoFDBBackgroundCommitInbox&) = delete;
  NoFDBBackgroundCommitInbox& operator=(const NoFDBBackgroundCommitInbox&) =
      delete;

  Status Init(uint32_t capacity) {
    if (capacity == 0) {
      return Status::InvalidArgument("NoFDB commit inbox is empty");
    }
    capacity_plus_one_ = capacity + 1;
    slots_.assign(capacity_plus_one_, nullptr);
    head_.store(0, std::memory_order_relaxed);
    tail_.store(0, std::memory_order_relaxed);
    return Status::OK();
  }

  bool TryPush(NoFDBBackgroundTask* task, uint32_t* depth_after_push) {
    const uint32_t tail = tail_.load(std::memory_order_relaxed);
    const uint32_t next_tail = Next(tail);
    const uint32_t head = head_.load(std::memory_order_acquire);
    if (next_tail == head) {
      return false;
    }
    slots_[tail] = task;
    tail_.store(next_tail, std::memory_order_release);
    if (depth_after_push != nullptr) {
      *depth_after_push = SizeFrom(head, next_tail);
    }
    return true;
  }

  bool TryPop(NoFDBBackgroundTask** task, uint32_t* depth_after_pop) {
    if (task == nullptr) {
      return false;
    }
    *task = nullptr;
    const uint32_t head = head_.load(std::memory_order_relaxed);
    const uint32_t tail = tail_.load(std::memory_order_acquire);
    if (head == tail) {
      return false;
    }
    *task = slots_[head];
    slots_[head] = nullptr;
    const uint32_t next_head = Next(head);
    head_.store(next_head, std::memory_order_release);
    if (depth_after_pop != nullptr) {
      *depth_after_pop = SizeFrom(next_head, tail);
    }
    return true;
  }

  uint32_t size() const {
    const uint32_t head = head_.load(std::memory_order_acquire);
    const uint32_t tail = tail_.load(std::memory_order_acquire);
    return SizeFrom(head, tail);
  }

  uint32_t capacity() const {
    return capacity_plus_one_ == 0 ? 0 : capacity_plus_one_ - 1;
  }

 private:
  uint32_t Next(uint32_t pos) const {
    return pos + 1 == capacity_plus_one_ ? 0 : pos + 1;
  }

  uint32_t SizeFrom(uint32_t head, uint32_t tail) const {
    if (tail >= head) {
      return tail - head;
    }
    return capacity_plus_one_ - head + tail;
  }

  std::vector<NoFDBBackgroundTask*> slots_;
  std::atomic<uint32_t> head_{0};
  std::atomic<uint32_t> tail_{0};
  uint32_t capacity_plus_one_ = 0;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_COMMIT_INBOX_H
