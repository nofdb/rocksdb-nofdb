#include "db/nofdb/io/nof_recovery_io.h"

#include <limits>

#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

NoFDBRecoveryIO::NoFDBRecoveryIO(NoFClient* nof_client)
    : nof_client_(nof_client) {}

NoFDBRecoveryIO::~NoFDBRecoveryIO() { Finish().PermitUncheckedError(); }

Status NoFDBRecoveryIO::Prepare(uint32_t max_outstanding) {
  if (nof_client_ == nullptr) {
    return Status::InvalidArgument("NoFDB recovery I/O client is null");
  }
  if (prepared_) {
    return Status::OK();
  }
  if (nof_client_->prepare_local_io(max_outstanding) != 0) {
    return Status::IOError("NoFDB recovery prepare_local_io failed");
  }
  prepared_ = true;
  return Status::OK();
}

Status NoFDBRecoveryIO::ReadRange(uint64_t byte_offset, void* buffer,
                                  uint64_t size,
                                  NoFIOEngineSource source) {
  if (buffer == nullptr || size == 0 ||
      size > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
    return Status::InvalidArgument("invalid NoFDB recovery read range");
  }
  Status status = Prepare(1);
  if (!status.ok()) {
    return status;
  }

  NoFSubmitCheckOp op;
  NoFIOHandle handle;
  const int rc = nof_client_->submit_prepared_local_read(
      &op, byte_offset, static_cast<uint32_t>(size), buffer, &handle, source);
  if (rc != 0) {
    return Status::IOError("NoFDB recovery read submit failed");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  for (;;) {
    nof_client_->poll_local_completions(0);
    completion = nof_client_->check_local_completion(handle);
    if (completion != NoFIOCompletionStatus::InProgress) {
      break;
    }
    port::AsmVolatilePause();
  }
  nof_client_->reap_prepared_local_io(&handle);
  if (completion != NoFIOCompletionStatus::Succeeded) {
    return Status::IOError("NoFDB recovery read failed");
  }
  return Status::OK();
}

Status NoFDBRecoveryIO::Finish() {
  if (!prepared_) {
    return Status::OK();
  }
  if (nof_client_ == nullptr || nof_client_->finish_local_io_epoch() != 0) {
    return Status::IOError("NoFDB recovery local I/O epoch not idle");
  }
  prepared_ = false;
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
