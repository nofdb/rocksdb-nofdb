#include "nof_op.h"
#include "nof_client.h"
#include "nof_initiator.h"

void NoFSubOp::cb(NoFSubOpRetCode r) 
{
  ret_code_ = r;
  nofcli_->nof_subop_cb(this, ret_code_);
}

void NoFSubOp::finish(NoFSubOpRetCode r)
{
  bool qp_failed = false;
  switch(r) {
    case NoFSubOpRetCode::Succeeded:
      nof_op_->add_succeeded_nodes();
      finished_ = true;
      break;
    case NoFSubOpRetCode::QPairFailed:
    case NoFSubOpRetCode::ConnMiss:
    case NoFSubOpRetCode::ConnectFailed:
      if (retry_policy_ == NoFSubOpRetryPolicy::NoRetry) {
        nof_op_->add_failed_nodes();
        finished_ = true;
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
      break;
    default:
      assert(0 == "unsupported ret code");
      break;
  }
  return ;
}

//------------------------------------------LOG_COMPLETTION-----------------------------------------------------------------
// void AppendCompleteFunction(void* ctx) {
//   LogOperationCompletion* completion = (LogOperationCompletion*)ctx;
//   completion->finished = true;
// }
//------------------------------------------LOG_COMPLETTION-----------------------------------------------------------------
