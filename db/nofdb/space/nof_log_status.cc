#include "nof_log_status.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{
Status FromStatus(NOFLOGStatus status) {
  switch (status) {
    case NOFLOGStatus::Success:
      return Status::OK();
    case NOFLOGStatus::InvalidArguments:
      return Status::InvalidArgument();
    case NOFLOGStatus::IOError:
      return Status::IOError();
    default:
      return Status::Corruption("Unknown error");
  }
}
} //namespace NOF_LOG_NAMESPACE

}