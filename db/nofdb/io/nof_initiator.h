#ifndef NOF_INITIATOR_H
#define NOF_INITIATOR_H

#include "nof_common.h"
#include "nof_conn.h"
#include "nof_op.h"

#define NOF_IO_RING_SIZE 32768
#define NOF_CMD_RING_SIZE 1024
#define NOF_MAX_CMD_RING_DEQUE 256
#define NOF_MAX_COMPLETION_PER_QPAIR 256

class NOFSubOp;

class NoFInitiator {
public:

  ~NoFInitiator();
  int init(int whoami, bool dpdk_init=true);
  void shutdown();
  static NoFInitiator* get_instance(); // one instance
  void enqueue_subop_to_background(NoFSubOp* subop);
  int submit_subop_on_qpair(NoFSubOp* subop, spdk_nvme_qpair* local_qpair);
  void connect(node_id_t node_id, bool qp_failed=false);
  void disconnect(node_id_t node_id);
  const nof_id_vec& get_node_ids() { return node_ids_; }
  NoFConn* get_conn(node_id_t node_id)  { return manager_.get_connect(node_id); } 
  
  uint64_t get_ns_size()    { return manager_.get_connect(whoami_)->ns_size_; }
  uint64_t get_block_num()  { return manager_.get_connect(whoami_)->ns_block_num_; }
  uint32_t get_block_size() { return manager_.get_connect(whoami_)->ns_block_size_; }
  uint32_t max_xfer_size()  { return manager_.get_connect(whoami_)->max_xfer_size_; }
  uint64_t get_ns_size(node_id_t node_id)    { return manager_.get_connect(node_id)->ns_size_; }
  uint64_t get_block_num(node_id_t node_id)  { return manager_.get_connect(node_id)->ns_block_num_; }
  uint32_t get_block_size(node_id_t node_id) { return manager_.get_connect(node_id)->ns_block_size_; }
  uint32_t max_xfer_size(node_id_t node_id)  { return manager_.get_connect(node_id)->max_xfer_size_; }

private:
  node_id_t whoami_;

  std::thread polling_thread_;
  std::thread dpdk_init_thread_;
  std::mutex dpdk_thread_mutex_;
  std::condition_variable dpdk_thread_condv_;

  NoFConnManager manager_; // NOTE: not pointer
  boost::lockfree::queue<NoFSubOp*, boost::lockfree::capacity<NOF_IO_RING_SIZE>> io_ring_queue_; // submit queue
  spdk_ring* cmd_ring_ = nullptr; // cmd queue

  std::mutex init_mutex_;
  std::atomic<bool> running_{false};
  bool stopped_ = false;
  bool env_exit_ = false;

  nof_id_vec node_ids_;
  std::map<node_id_t, spdk_nvme_transport_id> trid_map_;
  std::map<node_id_t, std::string> trid_str_map_;

  NoFInitiator(): manager_(this) {}

  void initiator_thread_process(int core_id);
  void poll_cmd_ring();
  uint32_t poll_io_ring();
  void join_env_thread();
  int init_connections();
  int parse_nof_addr_config(const std::string& input);
};

#endif // NOF_INITIATOR_H
