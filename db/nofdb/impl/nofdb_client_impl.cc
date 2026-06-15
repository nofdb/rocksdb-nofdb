#include "db/nofdb/nofdb_impl.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBImpl::Put(const WriteOptions& options, const Slice& key,
                      const Slice& value, uint64_t thread_id) {
  const bool use_foreground_wal =
      NoFDBConfig::wal_foreground_pipeline_enabled && !options.sync;
  if (!use_foreground_wal) {
    return Status::NotSupported(
        "NoFDB compact Put requires sync=false foreground WAL");
  }
  NoFDBQueuedForegroundTicket ticket;
  Status status = SubmitQueuedPut(options, key, value, thread_id, &ticket);
  if (status.ok()) {
    status = WaitQueuedWrite(&ticket);
    ReapQueuedWrite(&ticket);
  }
  return status;
}

Status NoFDBImpl::Put(const WriteOptions& options, const Slice& key,
                      const Slice& value) {
  uint64_t owner_thread_id = 0;
  Status status = ResolveSingleOwnerCompatibilityRoute("Put", &owner_thread_id);
  if (!status.ok()) {
    return status;
  }
  return Put(options, key, value, owner_thread_id);
}

Status NoFDBImpl::Get(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        PinnableSlice* value, std::string* timestamp) {
  std::string* val = new std::string;
  Status status = Get(options, key, val);
  *value = PinnableSlice(val);
  return status;
}

Status NoFDBImpl::Delete(const WriteOptions& options, const Slice& key,
                         uint64_t thread_id) {
  if (!NoFDBConfig::wal_foreground_pipeline_enabled || options.sync) {
    return Status::NotSupported(
        "NoFDB compact Delete requires sync=false foreground WAL");
  }
  NoFDBQueuedForegroundTicket ticket;
  Status status = SubmitQueuedDelete(options, key, thread_id, &ticket);
  if (status.ok()) {
    status = WaitQueuedWrite(&ticket);
    ReapQueuedWrite(&ticket);
  }
  return status;
}

Status NoFDBImpl::Delete(const WriteOptions& options, const Slice& key){
  uint64_t owner_thread_id = 0;
  Status status =
      ResolveSingleOwnerCompatibilityRoute("Delete", &owner_thread_id);
  if (!status.ok()) {
    return status;
  }
  return Delete(options, key, owner_thread_id);
}

Status NoFDBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
  return Write(options, updates, 0);
}

Status NoFDBImpl::Write(const WriteOptions& options, WriteBatch* updates,
                        uint64_t thread_id) {
  (void)options;
  (void)updates;
  (void)thread_id;
  return Status::NotSupported(
      "NoFDB WriteBatch path is disabled by the owner-local foreground "
      "lifecycle; use Put/Delete/Get with queued owner routing");
}

}  // namespace ROCKSDB_NAMESPACE
