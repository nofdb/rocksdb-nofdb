#ifndef NOF_CLIENT_H
#define NOF_CLIENT_H

#include "nof_common.h"
#include "nof_op.h"

class NoFSubOp;

#define NOF_OP_QUEUE_SIZE 8192

struct NoFClientIO{
  uint64_t offset;
  uint32_t len;
  void* buffer;
};

class NoFClient {
public:
  // Interface
  template <typename callback_t, typename ctx_t>
  int write(uint64_t offset, uint32_t len, void* buffer, callback_t cb_fn, ctx_t cb_ctx){
    NoFOpBase* nof_op = new NoFOp<callback_t, ctx_t>(NoFOpCode::Write, offset, len, buffer,
                                                     std::forward<callback_t>(cb_fn), std::forward<ctx_t>(cb_ctx));
    nof_subop_vec nof_subops;
    for (node_id_t node_id: node_ids_) {
      nof_subops.emplace_back(this, node_id, nof_op);
    }
    nof_op->set_subops(std::move(nof_subops));
    send_subops_to_initiator(nof_op);
    return 0;
  }

  template <typename callback_t, typename ctx_t>
  int read(uint64_t offset, uint32_t len, void* buffer, callback_t cb_fn, ctx_t cb_ctx){
    NoFOpBase* nof_op = new NoFOp<callback_t, ctx_t>(NoFOpCode::Read, offset, len, buffer,
                                                     std::forward<callback_t>(cb_fn), std::forward<ctx_t>(cb_ctx));
    nof_subop_vec nof_subops;
    nof_subops.emplace_back(this, whoami_, nof_op); // TODO: Load Balance
    nof_op->set_subops(std::move(nof_subops));
    send_subops_to_initiator(nof_op);
    return 0;
  }

  void resubmit(NoFSubOp* subop, bool qp_failed);

  int batch_write(const std::vector<NoFClientIO>& batch_ios);
  int batch_read(const std::vector<NoFClientIO>& batch_ios);
  int poll_batch_completion();

  void nof_subop_cb(NoFSubOp* subop, NoFSubOpRetCode rc);

  explicit NoFClient(node_id_t whoami_, bool is_flush_compaction=false);
  ~NoFClient() {}

  NoFInitiator* get_nof_initiator() { return initiator_; }
  void connect(node_id_t node_id, bool qp_failed=false);

private:
  void send_subops_to_initiator(NoFOpBase* nof_op);
  void send_subop_to_initiator(NoFSubOp* subop);

  node_id_t whoami_;
  NoFInitiator* initiator_ = nullptr;
  nof_id_vec node_ids_;
  bool is_flush_compaction_ = false;
};

#endif // NOF_CLIENT_H