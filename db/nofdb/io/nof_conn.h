#ifndef NOF_CONN_H
#define NOF_CONN_H

#include "nof_common.h"
#include "nof_op.h"

/**
 * @file    nof_conn_manager.h
 * @brief   NOF connection management system
 * 
 * @class   NoFConn
 * @brief   Represents a single NOF connection
 * Maintains connection object information including:
 * - Connection state
 * - Session parameters
 * @note    Only one instance per namespace
 * 
 * 
 * @class   NoFConnManager
 * @brief   Central management system for NOF connections
 * Responsibilities:
 * - Maintain registry of all active NoFConn instances
 * - Enforce singleton constraint per namespace
 * - Handle connection lifecycle operations
 */


class NoFSubOp;
class NoFInitiator;

struct NoFConnCmdCtx {
  NoFInitiatorCMDType cmd_type_;
  node_id_t node_id_;
  spdk_nvme_transport_id trid_;
  NoFConnCmdCtx() : cmd_type_(NoFInitiatorCMDType::Nop) {}
  NoFConnCmdCtx(node_id_t node_id) : cmd_type_(NoFInitiatorCMDType::Disconnect), node_id_(node_id) {}
  NoFConnCmdCtx(node_id_t node_id, spdk_nvme_transport_id& trid)
    : cmd_type_(NoFInitiatorCMDType::Connect), node_id_(node_id), trid_(trid) {}
};

struct NoFConn {
  node_id_t node_id_;
  spdk_nvme_transport_id trid_;
  spdk_nvme_ctrlr* ctrlr_ = nullptr;
  std::vector<spdk_nvme_qpair*> qpairs_;
  spdk_nvme_ns* ns_ = nullptr;
  spdk_nvme_probe_ctx* probe_ctx_ = nullptr;
  
  uint16_t num_qpair_        = 0;
  uint16_t qpair_cur_        = 0;
  uint64_t ns_size_          = 0;
  uint64_t ns_block_num_     = 0;
  uint32_t ns_block_size_    = 0;
  uint32_t max_xfer_size_    = 0;
  NoFTrafficClass traffic_class_ = NoFTrafficClass::kForeground;
  bool transport_tos_set_ = false;
  uint8_t transport_tos_ = 0;

  std::atomic<NoFConnState> state_ = NoFConnState::Disconnected;

  NoFConn(node_id_t node_id): node_id_(node_id) {}
  bool is_connected()   { return state_.load() == NoFConnState::Connected; }
  bool is_connecting()  { return state_.load() == NoFConnState::Connecting; }
  bool is_error()       { return state_.load() == NoFConnState::Disconnected; }
  void set_connected()  { state_.store(NoFConnState::Connected); }
  void set_connecting() { state_.store(NoFConnState::Connecting); }
  void set_error()      { state_.store(NoFConnState::Disconnected); }
};

class NoFConnManager {
private:
  node_id_t whoami_;
  NoFInitiator* initiator_;

  std::vector<NoFConn*> nof_conn_vec_;
  std::vector<int> proceeding_conns_;
  spdk_nvme_poll_group* poll_group_ = nullptr;
  std::chrono::steady_clock::time_point last_poll_ctrlr_time_;
  uint32_t alive_connection_count_ = 0;
  bool blocked_ = false;
  std::vector<spdk_nvme_qpair const*> failed_qpairs_;
  NoFTrafficClass traffic_class_ = NoFTrafficClass::kForeground;
  bool transport_tos_set_ = false;
  uint8_t transport_tos_ = 0;

  void attach_controller(NoFConn* conn);
  void reconnect(NoFConn* conn);
  void release_connection_for_shutdown(NoFConn* conn);

public:
  NoFConnManager(NoFInitiator* initiator,
                 NoFTrafficClass traffic_class = NoFTrafficClass::kForeground)
      : initiator_(initiator), traffic_class_(traffic_class) {}
  ~NoFConnManager(){
    if (poll_group_ != nullptr) {
      shutdown();
    }
  }
  int init(node_id_t whoami);
  void shutdown();

  void poll_ctrlr();
  uint32_t process_io_completion(uint32_t max_num_per_qpair);

  void connection_set_failed(NoFConn* conn);
  void connection_set_failed(spdk_nvme_qpair const* qpair);
  void mark_qpair_failed(spdk_nvme_qpair const* qpair) { failed_qpairs_.emplace_back(qpair); }

  NoFConn* get_connect(node_id_t node_id);
  void disconnect(node_id_t node_id);
  int connect(node_id_t node_id, spdk_nvme_transport_id const& trid, bool is_init=false);
  void set_transport_tos(uint8_t tos, bool enabled) {
    transport_tos_ = tos;
    transport_tos_set_ = enabled;
  }
  NoFTrafficClass traffic_class() const { return traffic_class_; }

  void poll_probe_async();
  int submit_io(NoFSubOp* subop, NoFConn* conn, spdk_nvme_qpair* local_qpair=nullptr);
};

#endif // NOF_CONN_H
