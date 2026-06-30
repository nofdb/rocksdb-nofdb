#include "nof_initiator.h"
#include <cstdlib>
#include <cstdio>
#include <cerrno>
#include <climits>
#include <cstring>
#include <sys/prctl.h>
#include "db/nofdb/nofdb_config_default.h"

namespace {

int NoFDBEffectiveSpdkShmId() {
  const char* env_shm_id = std::getenv("NOFDB_SPDK_SHM_ID");
  if (env_shm_id == nullptr || env_shm_id[0] == '\0') {
    return ROCKSDB_NAMESPACE::NoFDBConfig::shm_id;
  }
  char* end = nullptr;
  errno = 0;
  long parsed = std::strtol(env_shm_id, &end, 10);
  if (errno != 0 || end == env_shm_id || *end != '\0' ||
      parsed < 0 || parsed > INT_MAX) {
    std::cerr << "invalid NOFDB_SPDK_SHM_ID=" << env_shm_id
              << ", falling back to default shm_id "
              << ROCKSDB_NAMESPACE::NoFDBConfig::shm_id << std::endl;
    return ROCKSDB_NAMESPACE::NoFDBConfig::shm_id;
  }
  return static_cast<int>(parsed);
}

int NoFDBEffectiveSpdkMemSizeMb() {
  const char* env_mem_mb = std::getenv("NOFDB_SPDK_MEM_MB");
  if (env_mem_mb == nullptr || env_mem_mb[0] == '\0') {
    return ROCKSDB_NAMESPACE::NoFDBConfig::spdk_env_mem_size_mb;
  }
  char* end = nullptr;
  errno = 0;
  long parsed = std::strtol(env_mem_mb, &end, 10);
  if (errno != 0 || end == env_mem_mb || *end != '\0' ||
      parsed <= 0 || parsed > INT_MAX) {
    std::cerr << "invalid NOFDB_SPDK_MEM_MB=" << env_mem_mb
              << ", falling back to default mem_size_mb "
              << ROCKSDB_NAMESPACE::NoFDBConfig::spdk_env_mem_size_mb
              << std::endl;
    return ROCKSDB_NAMESPACE::NoFDBConfig::spdk_env_mem_size_mb;
  }
  return static_cast<int>(parsed);
}

bool NoFDBParseTransportTosEnv(const char* name, uint8_t* value) {
  const char* env_value = std::getenv(name);
  if (env_value == nullptr || env_value[0] == '\0') {
    return false;
  }
  char* end = nullptr;
  errno = 0;
  long parsed = std::strtol(env_value, &end, 10);
  if (errno != 0 || end == env_value || *end != '\0' || parsed < 0 ||
      parsed > 255) {
    std::cerr << "invalid " << name << "=" << env_value
              << ", expected 0..255" << std::endl;
    return false;
  }
  *value = static_cast<uint8_t>(parsed);
  return true;
}

bool NoFDBIsPcieTrid(const spdk_nvme_transport_id& trid) {
  return trid.trtype == SPDK_NVME_TRANSPORT_PCIE;
}

}  // namespace

NoFInitiator* NoFInitiator::get_instance()
{
  static NoFInitiator initiator;
  return &initiator;
}

NoFConnManager& NoFInitiator::manager_for(NoFTrafficClass traffic_class) {
  if (traffic_class == NoFTrafficClass::kBackground &&
      background_endpoint_enabled_) {
    return background_manager_;
  }
  return foreground_manager_;
}

const std::map<node_id_t, spdk_nvme_transport_id>& NoFInitiator::trid_map_for(
    NoFTrafficClass traffic_class) const {
  if (traffic_class == NoFTrafficClass::kBackground &&
      background_endpoint_enabled_) {
    return background_trid_map_;
  }
  return trid_map_;
}

const nof_id_vec& NoFInitiator::get_node_ids(NoFTrafficClass traffic_class) {
  if (traffic_class == NoFTrafficClass::kBackground &&
      background_endpoint_enabled_) {
    return background_node_ids_;
  }
  return node_ids_;
}

bool NoFInitiator::is_background_local_pcie(node_id_t node_id) const {
  if (!background_endpoint_enabled_) {
    return false;
  }
  auto it = background_trid_map_.find(node_id);
  return it != background_trid_map_.end() && NoFDBIsPcieTrid(it->second);
}

NoFTrafficClass NoFInitiator::effective_traffic_class(
    node_id_t node_id, NoFTrafficClass traffic_class) const {
  if (traffic_class == NoFTrafficClass::kBackground &&
      is_background_local_pcie(node_id)) {
    return NoFTrafficClass::kForeground;
  }
  return traffic_class;
}

NoFConn* NoFInitiator::get_conn(node_id_t node_id,
                                NoFTrafficClass traffic_class) {
  const NoFTrafficClass effective_class =
      effective_traffic_class(node_id, traffic_class);
  return manager_for(effective_class).get_connect(node_id);
}

NoFInitiator::~NoFInitiator()
{
  shutdown();
}

int NoFInitiator::submit_subop_on_qpair(NoFSubOp* subop,
                                        spdk_nvme_qpair* local_qpair,
                                        NoFTrafficClass traffic_class) {
  if (local_qpair == nullptr) {
    std::cerr << "local submit requires a local qpair" << std::endl;
    subop->cb(NoFSubOpRetCode::InternalError);
    return -1;
  }
  const NoFTrafficClass effective_class =
      effective_traffic_class(subop->node_id_, traffic_class);
  auto conn = get_conn(subop->node_id_, effective_class);
  return manager_for(effective_class).submit_io(subop, conn, local_qpair);
}

void NoFInitiator::poll_ctrlr() {
  foreground_manager_.poll_ctrlr();
  if (background_endpoint_enabled_) {
    background_manager_.poll_ctrlr();
  }
}

void NoFInitiator::connect(node_id_t node_id, bool qp_failed,
                           NoFTrafficClass traffic_class) {
  const NoFTrafficClass effective_class =
      effective_traffic_class(node_id, traffic_class);
  const auto& selected_trid_map = trid_map_for(effective_class);
  auto it = selected_trid_map.find(node_id);
  if(it == selected_trid_map.end()) {
    std::cerr << "node " << node_id << ", no valid trid" << std::endl;
    return ;
  }
  if(qp_failed) {
    std::cout<<"QP Failed, NoF Initiator reconnect conn, traffic_class: "
             << NoFTrafficClassName(effective_class)
             << ", node_id: "<< node_id <<std::endl;
    NoFConn* conn = manager_for(effective_class).get_connect(node_id);
    if (conn != nullptr) {
      conn->set_error();
    }
  }
  manager_for(effective_class).connect(node_id, it->second, true);
  return ;
}

void NoFInitiator::disconnect(node_id_t node_id,
                              NoFTrafficClass traffic_class) {
  const NoFTrafficClass effective_class =
      effective_traffic_class(node_id, traffic_class);
  manager_for(effective_class).disconnect(node_id);
  return ;
}

void NoFInitiator::join_env_thread()
{
  if(!dpdk_init_thread_.joinable()) return ;
  env_exit_ = true;
  dpdk_thread_condv_.notify_all();
  dpdk_init_thread_.join();
  return ;
}

int NoFInitiator::init(int whoami, bool dpdk_init)
{
  whoami_ = whoami;

  std::lock_guard<std::mutex> lg(init_mutex_);
  if (stopped_) {
    std::cerr << "initiator is stopped, cannot init" << std::endl;
    return -1;
  }
  if (initialized_) return 0;

  int rc = 0;

  if(dpdk_init) { // use a new thread to init env
    std::promise<int> env_ret_promise;
    auto env_ret = env_ret_promise.get_future(); // get result across thread
    if (dpdk_init_thread_.joinable()){
      std::cerr << "dpdk init thread running, will join" << std::endl;
      join_env_thread();
    }
    env_exit_ = false; // reset exit flag

    dpdk_init_thread_ = std::thread { [this](std::promise<int>&& env_ret_p){
      prctl(PR_SET_NAME, "nof_env_thread", 0, 0, 0); // set thread name
      spdk_env_opts env_opt;
      spdk_env_opts_init(&env_opt);
      env_opt.shm_id = NoFDBEffectiveSpdkShmId();
      const int core_id =
          ROCKSDB_NAMESPACE::NoFDBConfig::initiator_core_id + whoami_;
      char core_mask[32];
      std::snprintf(core_mask, sizeof(core_mask), "0x%llx",
                    1ULL << static_cast<unsigned int>(core_id));
      const char* env_core_mask = std::getenv("NOFDB_SPDK_CORE_MASK");
      env_opt.core_mask =
          (env_core_mask != nullptr && env_core_mask[0] != '\0')
              ? env_core_mask
              : core_mask;
      env_opt.mem_size = NoFDBEffectiveSpdkMemSizeMb();
      const char* iova_mode = std::getenv("NOFDB_SPDK_IOVA_MODE");
      if (iova_mode != nullptr && iova_mode[0] != '\0') {
        env_opt.iova_mode = iova_mode;
      }
      std::cout << "NoFDB SPDK env init: shm_id=" << env_opt.shm_id
                << " core_mask=" << env_opt.core_mask
                << " mem_size_mb=" << env_opt.mem_size
                << " iova_mode="
                << (env_opt.iova_mode == nullptr ? "" : env_opt.iova_mode)
                << std::endl;
      int rc = spdk_env_init(&env_opt);
      std::cout << "NoFDB SPDK env init returned: rc=" << rc << std::endl;
      if (rc < 0) {
        std::cerr << "failed to init env, please use root and alloc hugepages, rc " << rc << std::endl;
        env_ret_p.set_value(rc);
        return ;
      }
      spdk_unaffinitize_thread();
      env_ret_p.set_value(0);
      // env init succeed
      std::unique_lock<std::mutex> lock {dpdk_thread_mutex_};
      dpdk_thread_condv_.wait(lock, [this]() { return env_exit_; }); // wait for exit condv
      // env exit
      spdk_env_fini();
    }, std::move(env_ret_promise) };

    rc = env_ret.get();
    if (rc < 0) {
      join_env_thread();
      return rc;
    }
  }

  std::cerr << "NoFInitiator manager init begin: whoami="
            << static_cast<unsigned int>(whoami_) << std::endl;
  rc = foreground_manager_.init(whoami_); // init poll group
  if (rc < 0) {
    std::cerr << "failed to init foreground manager" << std::endl;
    foreground_manager_.shutdown();
    join_env_thread();
    return rc;
  }
  rc = background_manager_.init(whoami_);
  if (rc < 0) {
    std::cerr << "failed to init background manager" << std::endl;
    background_manager_.shutdown();
    foreground_manager_.shutdown();
    join_env_thread();
    return rc;
  }
  std::cerr << "NoFInitiator manager init done: whoami="
            << static_cast<unsigned int>(whoami_) << std::endl;
  running_.store(true, std::memory_order_release);

  std::cerr << "NoFInitiator connections init begin: whoami="
            << static_cast<unsigned int>(whoami_) << std::endl;
  rc = init_connections();
  if (rc < 0) {
    std::cerr << "failed to init connections" << std::endl;
    background_manager_.shutdown();
    foreground_manager_.shutdown();
    running_.store(false, std::memory_order_release);
    join_env_thread();
    return rc;
  }
  std::cerr << "NoFInitiator connections init done: whoami="
            << static_cast<unsigned int>(whoami_) << std::endl;

  initialized_ = true;
  return rc;
}

int NoFInitiator::init_connections()
{
  int rc = 0;
  // FIXED
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:192.168.246.133 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.1 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:188.188.75.99 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:188.188.75.100 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1";
  const char* env_legacy_addr_conf = std::getenv("NOFDB_SERVER_ADDRS");
  const char* env_foreground_addr_conf =
      std::getenv("NOFDB_FOREGROUND_SERVER_ADDRS");
  const char* env_background_addr_conf =
      std::getenv("NOFDB_BACKGROUND_SERVER_ADDRS");
  std::string foreground_addr_conf =
      (env_foreground_addr_conf != nullptr &&
       env_foreground_addr_conf[0] != '\0')
          ? env_foreground_addr_conf
          : ((env_legacy_addr_conf != nullptr &&
              env_legacy_addr_conf[0] != '\0')
                 ? env_legacy_addr_conf
                 : ROCKSDB_NAMESPACE::NoFDBConfig::server_addrs);
  background_endpoint_enabled_ =
      env_background_addr_conf != nullptr && env_background_addr_conf[0] != '\0';
  std::string background_addr_conf =
      background_endpoint_enabled_ ? env_background_addr_conf
                                   : foreground_addr_conf;

  uint8_t foreground_tos = 0;
  uint8_t background_tos = 0;
  const bool foreground_tos_set = NoFDBParseTransportTosEnv(
      "NOFDB_FOREGROUND_NVMF_TRANSPORT_TOS", &foreground_tos);
  const bool background_tos_set = NoFDBParseTransportTosEnv(
      "NOFDB_BACKGROUND_NVMF_TRANSPORT_TOS", &background_tos);
  foreground_manager_.set_transport_tos(foreground_tos, foreground_tos_set);
  background_manager_.set_transport_tos(background_tos, background_tos_set);
  node_ids_.clear();
  background_node_ids_.clear();
  trid_map_.clear();
  background_trid_map_.clear();
  trid_str_map_.clear();
  background_trid_str_map_.clear();

  std::cerr << "NoFInitiator foreground addr config: "
            << foreground_addr_conf << std::endl;
  std::cerr << "NoFInitiator background endpoint enabled: "
            << (background_endpoint_enabled_ ? 1 : 0) << std::endl;
  if (background_endpoint_enabled_) {
    std::cerr << "NoFInitiator background addr config: "
              << background_addr_conf << std::endl;
  }
  std::cerr << "NoFInitiator foreground transport_tos_set="
            << (foreground_tos_set ? 1 : 0) << " transport_tos="
            << static_cast<unsigned int>(foreground_tos) << std::endl;
  std::cerr << "NoFInitiator background transport_tos_set="
            << (background_tos_set ? 1 : 0) << " transport_tos="
            << static_cast<unsigned int>(background_tos) << std::endl;

  rc = parse_nof_addr_config(foreground_addr_conf, &trid_map_,
                             &trid_str_map_);
  if (rc < 0) {
    std::cerr << "failed to parse foreground nof addr config" << std::endl;
    return rc;
  }
  if (background_endpoint_enabled_) {
    rc = parse_nof_addr_config(background_addr_conf, &background_trid_map_,
                               &background_trid_str_map_);
    if (rc < 0) {
      std::cerr << "failed to parse background nof addr config" << std::endl;
      return rc;
    }
  }

  for (const auto& pair: trid_map_) {
    const auto& trid = pair.second;
    std::cerr << "NoFInitiator connect begin: traffic_class=foreground node="
              << static_cast<unsigned int>(pair.first)
              << " trtype=" << trid.trstring
              << " traddr=" << trid.traddr
              << " trsvcid=" << trid.trsvcid
              << " subnqn=" << trid.subnqn << std::endl;
    rc = foreground_manager_.connect(pair.first, pair.second, true);
    if (rc < 0) {
      std::cerr << "failed to connect to foreground nof target" << std::endl;
      return rc;
    }
    std::cerr << "NoFInitiator connect done: traffic_class=foreground node="
              << static_cast<unsigned int>(pair.first) << std::endl;
    node_ids_.emplace_back(pair.first);
  }

  if (background_endpoint_enabled_) {
    for (const auto& pair: background_trid_map_) {
      const auto& trid = pair.second;
      if (NoFDBIsPcieTrid(trid)) {
        NoFConn* foreground_conn =
            foreground_manager_.get_connect(pair.first);
        if (foreground_conn == nullptr || !foreground_conn->is_connected()) {
          std::cerr << "background local PCIe endpoint has no connected "
                    << "foreground controller, node="
                    << static_cast<unsigned int>(pair.first) << std::endl;
          return -1;
        }
        std::cerr << "NoFInitiator connect reuse: traffic_class=background "
                  << "node=" << static_cast<unsigned int>(pair.first)
                  << " uses foreground PCIe controller" << std::endl;
        background_node_ids_.emplace_back(pair.first);
        continue;
      }
      std::cerr << "NoFInitiator connect begin: traffic_class=background node="
                << static_cast<unsigned int>(pair.first)
                << " trtype=" << trid.trstring
                << " traddr=" << trid.traddr
                << " trsvcid=" << trid.trsvcid
                << " subnqn=" << trid.subnqn << std::endl;
      rc = background_manager_.connect(pair.first, pair.second, true);
      if (rc < 0) {
        std::cerr << "failed to connect to background nof target" << std::endl;
        return rc;
      }
      std::cerr << "NoFInitiator connect done: traffic_class=background node="
                << static_cast<unsigned int>(pair.first) << std::endl;
      background_node_ids_.emplace_back(pair.first);
    }
  }
  return 0;
}

int NoFInitiator::parse_nof_addr_config(
    const std::string& addr_config,
    std::map<node_id_t, spdk_nvme_transport_id>* trid_map,
    std::map<node_id_t, std::string>* trid_str_map)
{
  if (trid_map == nullptr || trid_str_map == nullptr) {
    return -1;
  }
  std::string item;
  std::stringstream ss(addr_config);
  while (std::getline(ss, item, '|')) {
    if(item.empty()) continue;
    std::stringstream itemStream(item);
    std::string node_id_str, trid_str;
    if (std::getline(itemStream, node_id_str, ',') && std::getline(itemStream, trid_str)) {
      try {
        node_id_t node_id = std::stoi(node_id_str);
        struct spdk_nvme_transport_id trid;
        std::memset(&trid, 0, sizeof(trid));
        if (spdk_nvme_transport_id_parse(&trid, trid_str.c_str()) != 0) {
          std::cerr << "Parse nof addr config error: invalid transport id format: " << trid_str << std::endl;
          return -1;
        }
        (*trid_map)[node_id] = trid;
        (*trid_str_map)[node_id] = trid_str;
      } catch (const std::invalid_argument& e) {
        std::cerr << "Parse nof addr config error: invalid node id format:" << node_id_str << std::endl;
        return -1;
      } catch (const std::out_of_range& e) {
        std::cerr << "Parse nof addr config error: node id out of range:" << node_id_str << std::endl;
        return -1;
      }
    } else {
      std::cerr << "Parse nof addr config error: cannot parse string." << std::endl;
      return -1;
    }
  }
  return 0;
}

void NoFInitiator::shutdown()
{
  std::lock_guard<std::mutex> lg(init_mutex_);
  if (stopped_) return ;
  stopped_ = true;
  running_.store(false, std::memory_order_release);
  background_manager_.shutdown();
  foreground_manager_.shutdown();
  initialized_ = false;
  join_env_thread();
  return ;
}
