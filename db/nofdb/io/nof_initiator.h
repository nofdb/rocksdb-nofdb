#ifndef NOF_INITIATOR_H
#define NOF_INITIATOR_H

#include "nof_common.h"
#include "nof_conn.h"
#include "nof_op.h"

#define NOF_MAX_COMPLETION_PER_QPAIR 256

class NOFSubOp;

class NoFInitiator {
public:

  ~NoFInitiator();
  int init(int whoami, bool dpdk_init=true);
  void shutdown();
  static NoFInitiator* get_instance(); // one instance
  int submit_subop_on_qpair(
      NoFSubOp* subop, spdk_nvme_qpair* local_qpair,
      NoFTrafficClass traffic_class = NoFTrafficClass::kForeground);
  void poll_ctrlr();
  void connect(node_id_t node_id, bool qp_failed=false,
               NoFTrafficClass traffic_class = NoFTrafficClass::kForeground);
  void disconnect(
      node_id_t node_id,
      NoFTrafficClass traffic_class = NoFTrafficClass::kForeground);
  const nof_id_vec& get_node_ids(
      NoFTrafficClass traffic_class = NoFTrafficClass::kForeground);
  NoFConn* get_conn(
      node_id_t node_id,
      NoFTrafficClass traffic_class = NoFTrafficClass::kForeground);
  
  uint64_t get_ns_size()    { return get_conn(whoami_)->ns_size_; }
  uint64_t get_block_num()  { return get_conn(whoami_)->ns_block_num_; }
  uint32_t get_block_size() { return get_conn(whoami_)->ns_block_size_; }
  uint32_t max_xfer_size()  { return get_conn(whoami_)->max_xfer_size_; }
  uint64_t get_ns_size(node_id_t node_id)    { return get_conn(node_id)->ns_size_; }
  uint64_t get_block_num(node_id_t node_id)  { return get_conn(node_id)->ns_block_num_; }
  uint32_t get_block_size(node_id_t node_id) { return get_conn(node_id)->ns_block_size_; }
  uint32_t max_xfer_size(node_id_t node_id)  { return get_conn(node_id)->max_xfer_size_; }

private:
  node_id_t whoami_;

  std::thread dpdk_init_thread_;
  std::mutex dpdk_thread_mutex_;
  std::condition_variable dpdk_thread_condv_;

  NoFConnManager foreground_manager_; // NOTE: not pointer
  NoFConnManager background_manager_;

  std::mutex init_mutex_;
  std::atomic<bool> running_{false};
  bool initialized_ = false;
  bool stopped_ = false;
  bool env_exit_ = false;
  bool background_endpoint_enabled_ = false;

  nof_id_vec node_ids_;
  nof_id_vec background_node_ids_;
  std::map<node_id_t, spdk_nvme_transport_id> trid_map_;
  std::map<node_id_t, spdk_nvme_transport_id> background_trid_map_;
  std::map<node_id_t, std::string> trid_str_map_;
  std::map<node_id_t, std::string> background_trid_str_map_;

  NoFInitiator()
      : foreground_manager_(this, NoFTrafficClass::kForeground),
        background_manager_(this, NoFTrafficClass::kBackground) {}

  void join_env_thread();
  int init_connections();
  int parse_nof_addr_config(
      const std::string& input,
      std::map<node_id_t, spdk_nvme_transport_id>* trid_map,
      std::map<node_id_t, std::string>* trid_str_map);
  NoFConnManager& manager_for(NoFTrafficClass traffic_class);
  const std::map<node_id_t, spdk_nvme_transport_id>& trid_map_for(
      NoFTrafficClass traffic_class) const;
  NoFTrafficClass effective_traffic_class(
      node_id_t node_id, NoFTrafficClass traffic_class) const;
  bool is_background_local_pcie(node_id_t node_id) const;
};

#endif // NOF_INITIATOR_H
