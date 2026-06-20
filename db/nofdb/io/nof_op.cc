#include "nof_op.h"
#include "nof_client.h"
#include "nof_initiator.h"

void NoFSubOp::cb(NoFSubOpRetCode r) 
{
  if (finished_) {
    return;
  }
  MarkLatencyCompleted();
  if (nofcli_ == nullptr || nof_op_ == nullptr) {
    ret_code_ = r;
    finished_ = true;
    return;
  }
  ret_code_ = r;
  nofcli_->nof_subop_cb(this, ret_code_);
}

void NoFSubOp::finish(NoFSubOpRetCode r)
{
  if (finished_ || nof_op_ == nullptr) {
    return;
  }
  MarkLatencyCompleted();
  bool qp_failed = false;
  bool terminal = false;
  switch(r) {
    case NoFSubOpRetCode::Succeeded:
      nof_op_->add_succeeded_nodes();
      finished_ = true;
      terminal = true;
      break;
    case NoFSubOpRetCode::QPairFailed:
    case NoFSubOpRetCode::ConnMiss:
    case NoFSubOpRetCode::ConnectFailed:
      if (retry_policy_ == NoFSubOpRetryPolicy::NoRetry) {
        nof_op_->add_failed_nodes();
        finished_ = true;
        terminal = true;
        break;
      }
      qp_failed = true;
      nofcli_->connect(node_id_, qp_failed); // reconnect
      [[fallthrough]]; // C++17
    case NoFSubOpRetCode::QPairStillFailed:
    case NoFSubOpRetCode::ConnStillMiss:
    case NoFSubOpRetCode::ConnectStillFailed:
      if (retry_policy_ == NoFSubOpRetryPolicy::NoRetry) {
        nof_op_->add_failed_nodes();
        finished_ = true;
        terminal = true;
        break;
      }
      nofcli_->resubmit(this, qp_failed); // resubmit;
      std::cerr << "resubmit: " << static_cast<unsigned int>(node_id_) << ", " << to_string(r) << std::endl;
      break;
    case NoFSubOpRetCode::Canceled:
    case NoFSubOpRetCode::Timeout:
    case NoFSubOpRetCode::InitiatorShutdown:
    case NoFSubOpRetCode::NSInvalid:
    case NoFSubOpRetCode::InternalError:
    case NoFSubOpRetCode::UnknownError:
    case NoFSubOpRetCode::IOError:
      nof_op_->add_failed_nodes();
      finished_ = true;
      terminal = true;
      break;
    default:
      assert(0 == "unsupported ret code");
      break;
  }
  if (terminal) {
    nof_op_ = nullptr;
    nofcli_ = nullptr;
  }
  return ;
}

void NoFSubOp::MarkLatencySubmitted()
{
  latency_submitted_ = true;
  latency_completed_ = false;
  latency_submit_ns_ = NoFMonotonicNowNs();
  latency_complete_ns_ = 0;
}

void NoFSubOp::MarkLatencyCompleted()
{
  if (latency_completed_) {
    return;
  }
  latency_completed_ = true;
  latency_complete_ns_ = NoFMonotonicNowNs();
}

//------------------------------------------LOG_COMPLETTION-----------------------------------------------------------------
// void AppendCompleteFunction(void* ctx) {
//   LogOperationCompletion* completion = (LogOperationCompletion*)ctx;
//   completion->finished = true;
// }
//------------------------------------------LOG_COMPLETTION-----------------------------------------------------------------
