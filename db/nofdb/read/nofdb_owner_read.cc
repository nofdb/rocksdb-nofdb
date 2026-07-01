#include "db/nofdb/nofdb_impl.h"

#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

namespace {

class SpinLockGuard {
 public:
  explicit SpinLockGuard(SpinLock* lock) : lock_(lock) {
    if (lock_ != nullptr) {
      lock_->lock();
    }
  }

  SpinLockGuard(const SpinLockGuard&) = delete;
  SpinLockGuard& operator=(const SpinLockGuard&) = delete;

  ~SpinLockGuard() {
    if (lock_ != nullptr) {
      lock_->unlock();
    }
  }

 private:
  SpinLock* lock_;
};

void CaptureOwnerMemtableRefs(NoFDBForegroundOwnerState* owner,
                              std::vector<NoFDBMemtable*>* memtables) {
  if (owner == nullptr || memtables == nullptr) {
    return;
  }

  NoFDBForegroundEpoch* epoch = nullptr;
  for (;;) {
    epoch = owner->active.published_epoch.load(std::memory_order_acquire);
    if (epoch == nullptr || epoch->TryEnter()) {
      break;
    }
    port::AsmVolatilePause();
  }
  NoFDBForegroundEpochGuard guard(epoch);
  if (epoch != nullptr && epoch->memtable() != nullptr) {
    epoch->memtable()->Ref();
    memtables->push_back(epoch->memtable());
  }
  owner->sealed_epochs.RefMemtables(memtables);
}

}  // namespace

Status NoFDBImpl::CaptureOwnerPointReadRefs(
    uint64_t owner_thread_id, std::vector<NoFDBMemtable*>* memtables,
    NoFDBVersion** version, SequenceNumber* sequence) {
  if (memtables == nullptr || version == nullptr || sequence == nullptr) {
    return Status::InvalidArgument("invalid NoFDB point-read ref output");
  }
  memtables->clear();
  *version = nullptr;
  *sequence = 0;

  NoFDBForegroundRoute route;
  Status status = ResolveTrustedForegroundOwner(owner_thread_id, &route);
  if (!status.ok()) {
    return status;
  }

  {
    SpinLockGuard lock(_lock_imm_and_version_ref);
    NoFDBForegroundOwnerState* owner = GetForegroundOwner(route.owner_id);
    if (owner == nullptr) {
      return Status::InvalidArgument("invalid NoFDB read owner");
    }

    CaptureOwnerMemtableRefs(owner, memtables);
    NoFDBVersion* current = versions_->current();
    if (current == nullptr) {
      for (NoFDBMemtable* memtable : *memtables) {
        if (memtable != nullptr) {
          memtable->Unref();
        }
      }
      memtables->clear();
      return Status::Corruption("NoFDB current version is null");
    }
    current->Ref();
    *version = current;
    *sequence = owner->applied_sequence.load(std::memory_order_acquire);
  }

  return Status::OK();
}

void NoFDBImpl::ReleasePointReadRefs(std::vector<NoFDBMemtable*>* memtables,
                                     NoFDBVersion** version) {
  if (memtables != nullptr) {
    for (NoFDBMemtable* memtable : *memtables) {
      if (memtable != nullptr) {
        memtable->Unref();
      }
    }
    memtables->clear();
  }
  if (version != nullptr && *version != nullptr) {
    SpinLockGuard lock(_lock_imm_and_version_ref);
    (*version)->Unref();
    *version = nullptr;
  }
}

bool NoFDBImpl::LookupPointReadMemtables(
    const ReadOptions& options, const LookupKey& lkey,
    const std::vector<NoFDBMemtable*>& memtables, std::string* value,
    Status* status) {
  SequenceNumber newest_sequence = 0;
  SequenceNumber candidate_sequence = 0;
  bool found = false;
  std::string candidate_value;
  Status candidate_status;
  Status newest_status;

  for (NoFDBMemtable* memtable : memtables) {
    if (memtable == nullptr) {
      continue;
    }
    if (!memtable->Get(options, lkey, &candidate_value, &candidate_status,
                       &candidate_sequence)) {
      continue;
    }
    if (!found || candidate_sequence > newest_sequence) {
      found = true;
      newest_sequence = candidate_sequence;
      newest_status = candidate_status;
      if (value != nullptr) {
        *value = candidate_value;
      }
    }
  }

  if (!found) {
    return false;
  }
  if (status != nullptr) {
    *status = newest_status.ok() ? Status::OK() : newest_status;
  }
  if (status != nullptr && status->IsNotFound() && value != nullptr) {
    value->clear();
  }
  return true;
}

Status NoFDBImpl::Get(const ReadOptions& options, const Slice& key,
                      uint64_t owner_thread_id, std::string* value) {
  if (value == nullptr) {
    return Status::InvalidArgument("NoFDB read value output is null");
  }
  value->clear();

  NoFDBQueuedForegroundTicket ticket;
  Status status =
      SubmitQueuedGet(options, key, owner_thread_id, value, &ticket);
  if (status.ok()) {
    status = WaitQueuedRead(&ticket);
    ReapQueuedRead(&ticket);
  }
  return status;
}

Status NoFDBImpl::Get(const ReadOptions& options, const Slice& key,
                      std::string* value) {
  uint64_t owner_thread_id = 0;
  Status status = ResolveSingleOwnerCompatibilityRoute("Get", &owner_thread_id);
  if (!status.ok()) {
    if (value != nullptr) {
      value->clear();
    }
    return status;
  }
  return Get(options, key, owner_thread_id, value);
}

}  // namespace ROCKSDB_NAMESPACE
