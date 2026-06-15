#include "nof_initiator.h"
#include <cstdio>
#include <sys/prctl.h>
# include <sched.h>
#include "db/nofdb/nofdb_config_default.h"

NoFInitiator* NoFInitiator::get_instance()
{
  static NoFInitiator initiator;
  return &initiator;
}

NoFInitiator::~NoFInitiator()
{
  shutdown();
}

void NoFInitiator::enqueue_subop_to_background(NoFSubOp* subop) {
  bool res = io_ring_queue_.push(subop);
  if (!res) {
    std::cerr << "node id" << static_cast<unsigned int>(subop->node_id_)
              << " push queue failed " << std::endl;
    assert("push io ring queue failed" == 0);
  }
}

int NoFInitiator::submit_subop_on_qpair(NoFSubOp* subop,
                                        spdk_nvme_qpair* local_qpair) {
  if (local_qpair == nullptr) {
    std::cerr << "local submit requires a local qpair" << std::endl;
    subop->cb(NoFSubOpRetCode::InternalError);
    return -1;
  }
  auto conn = get_conn(subop->node_id_);
  return manager_.submit_io(subop, conn, local_qpair);
}

void NoFInitiator::connect(node_id_t node_id, bool qp_failed) {
  auto it = trid_map_.find(node_id);
  if(it == trid_map_.end()) {
    std::cerr << "node " << node_id << ", no valid trid" << std::endl;
    return ;
  }
  if(qp_failed) {
    std::cout<<"QP Failed, NoF Initiator reconnect conn, node_id: "<< node_id <<std::endl;
    manager_.get_connect(node_id)->set_error();
  }
  auto cmd = new NoFConnCmdCtx(node_id, it->second);
  assert(spdk_ring_enqueue(cmd_ring_, reinterpret_cast<void**>(&cmd), 1, nullptr));
  return ;
}

void NoFInitiator::disconnect(node_id_t node_id) {
  auto cmd = new NoFConnCmdCtx(node_id);
  spdk_ring_enqueue(cmd_ring_, reinterpret_cast<void**>(&cmd), 1, nullptr);
  return ;
}

void NoFInitiator::initiator_thread_process(int core_id)
{
  prctl(PR_SET_NAME, "nof_initiator_thread", 0, 0, 0); // set thread name for monitor

  // FUP-002: replace this startup guard with an explicit initiator lifecycle
  // state before optimizing lower I/O thread startup.
  std::this_thread::sleep_for(std::chrono::seconds(1));

  // bind core
  cpu_set_t cpu_set;
  CPU_ZERO(&cpu_set);
  CPU_SET(core_id, &cpu_set);
  if (pthread_setaffinity_np(polling_thread_.native_handle(), sizeof(cpu_set_t), &cpu_set) != 0) {
    std::cerr << "Error binding thread to CPU core " << core_id << std::endl;
  }

  std::cout << "Initiator is bound to core " << core_id << std::endl;

  uint32_t inflight = 0;

  // uint32_t nof_max_completion_per_qpair = 256; // FUP-002: config policy.
  while(running_.load(std::memory_order_acquire)) {
    // 1. poll cmd; 2. poll manager completion; 3. poll cmd
    poll_cmd_ring();
    if (!running_.load(std::memory_order_acquire)) break;
    manager_.poll_ctrlr();
    manager_.poll_probe_async();

    uint32_t submit_num = poll_io_ring(); //submit io  
    uint32_t finish_num =
        manager_.process_io_completion(NOF_MAX_COMPLETION_PER_QPAIR);

    inflight += submit_num;
    inflight -= finish_num;
  }
  return ;
}

void NoFInitiator::poll_cmd_ring()
{
  void* cmds[NOF_MAX_CMD_RING_DEQUE];
  size_t dequeued, wanted = NOF_MAX_CMD_RING_DEQUE;
  do {
    dequeued = spdk_ring_dequeue(cmd_ring_, reinterpret_cast<void**>(&cmds), wanted);
    for (size_t i = 0; i < dequeued; ++i) {
      auto cmd_ctx = reinterpret_cast<NoFConnCmdCtx*>(cmds[i]);
      switch(cmd_ctx->cmd_type_) {
        case NoFInitiatorCMDType::Connect:
          manager_.connect(cmd_ctx->node_id_, cmd_ctx->trid_);
          break;
        case NoFInitiatorCMDType::Disconnect:
          manager_.disconnect(cmd_ctx->node_id_);
          break;
        case NoFInitiatorCMDType::Shutdown:
          running_.store(false, std::memory_order_release);
          break;
        default:
          std::cerr << "unexpected cmd type: " << static_cast<int>(cmd_ctx->cmd_type_) << std::endl;
          break;
      }
      delete cmd_ctx;
    }
  } while (dequeued == wanted);
  return ;
}

uint32_t NoFInitiator::poll_io_ring()
{
  int ret = 0;
  NoFSubOp* subop;
  while (io_ring_queue_.pop(subop)) {
    auto conn = get_conn(subop->node_id_);
    manager_.submit_io(subop, conn);
    ret++;
  }
  return ret;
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
  if (polling_thread_.joinable()) return 0;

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
      env_opt.shm_id = ROCKSDB_NAMESPACE::NoFDBConfig::shm_id;
      const int core_id =
          ROCKSDB_NAMESPACE::NoFDBConfig::initiator_core_id + whoami_;
      char core_mask[32];
      std::snprintf(core_mask, sizeof(core_mask), "0x%llx",
                    1ULL << static_cast<unsigned int>(core_id));
      env_opt.core_mask = core_mask;
      env_opt.mem_size = ROCKSDB_NAMESPACE::NoFDBConfig::spdk_env_mem_size_mb;
      int rc = spdk_env_init(&env_opt);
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

  cmd_ring_ = spdk_ring_create(SPDK_RING_TYPE_MP_SC, NOF_IO_RING_SIZE, SPDK_ENV_SOCKET_ID_ANY);
  if (!cmd_ring_) {
    rc = -ENOMEM;
    std::cerr << "failed to alloc cmd ring" << std::endl;
    join_env_thread();
    return rc;
  }
  rc = manager_.init(whoami_); // init poll group
  if (rc < 0) {
    std::cerr << "failed to init manager" << std::endl;
    manager_.shutdown();
    spdk_ring_free(cmd_ring_);
    join_env_thread();
    return rc;
  }
  running_.store(true, std::memory_order_release);
  // core_id should get from config
  int core_id = ROCKSDB_NAMESPACE::NoFDBConfig::initiator_core_id + whoami_;
  polling_thread_ = std::thread(&NoFInitiator::initiator_thread_process, this, core_id);

  rc = init_connections();
  if (rc < 0) {
    std::cerr << "failed to init connections" << std::endl;
    return rc;
  }

  return rc;
}

int NoFInitiator::init_connections()
{
  int rc = 0;
  // FIXED
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:192.168.246.133 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.1 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
  //std::string addr_conf = "0,trtype:rdma adrfam:IPv4 traddr:188.188.75.99 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:188.188.75.100 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1";
  std::string addr_conf = ROCKSDB_NAMESPACE::NoFDBConfig::server_addrs;
  rc = parse_nof_addr_config(addr_conf);
  if (rc < 0) {
    std::cerr << "failed to parse nof addr config" << std::endl;
    return rc;
  }
  for (const auto& pair: trid_map_) {
    rc = manager_.connect(pair.first, pair.second, true);
    if (rc < 0) {
      std::cerr << "failed to connect to nof target" << std::endl;
      return rc;
    }
    node_ids_.emplace_back(pair.first);
  }
  return 0;
}

int NoFInitiator::parse_nof_addr_config(const std::string& addr_config)
{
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
        if (spdk_nvme_transport_id_parse(&trid, trid_str.c_str()) != 0) {
          std::cerr << "Parse nof addr config error: invalid transport id format: " << trid_str << std::endl;
          return -1;
        }
        trid_map_[node_id] = trid;
        trid_str_map_[node_id] = trid_str;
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
  if (polling_thread_.joinable()) {
    if (cmd_ring_ != nullptr) {
      auto cmd = new NoFConnCmdCtx();
      cmd->cmd_type_ = NoFInitiatorCMDType::Shutdown;
      if (!spdk_ring_enqueue(cmd_ring_, reinterpret_cast<void**>(&cmd), 1,
                             nullptr)) {
        delete cmd;
      }
    }
    polling_thread_.join();
  }
  NoFSubOp* subop;
  while (io_ring_queue_.pop(subop)) {
    subop->cb(NoFSubOpRetCode::InitiatorShutdown);
  }
  if (cmd_ring_ != nullptr) {
    NoFConnCmdCtx* cmd;
    while (spdk_ring_dequeue(cmd_ring_, reinterpret_cast<void**>(&cmd), 1)) {
      delete cmd;
    }
    assert(spdk_ring_count(cmd_ring_) == 0);
    spdk_ring_free(cmd_ring_);
    cmd_ring_ = nullptr;
  }
  manager_.shutdown();
  join_env_thread();
  return ;
}
