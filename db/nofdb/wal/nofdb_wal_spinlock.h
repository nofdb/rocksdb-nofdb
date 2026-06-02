#ifndef NOFDB_WAL_SPINLOCK_H
#define NOFDB_WAL_SPINLOCK_H

#include <atomic>

namespace ROCKSDB_NAMESPACE {

class SpinLock {
    std::atomic<bool> locked{false};

public:
    void lock() {
        bool expected = false;
        while (!locked.compare_exchange_weak(expected, true, std::memory_order_seq_cst, std::memory_order_relaxed)) {
            expected = false;
        }
    }

    void unlock() {
        locked.store(false, std::memory_order_seq_cst);
    }
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WAL_SPINLOCK_H
