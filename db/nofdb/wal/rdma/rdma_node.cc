#include "rdma_node.h"

NOFRdmaNode::NOFRdmaNode(int send_num, int id, uint64_t addr, uint64_t buffer_size, uint64_t thread_num): id(id), cm_id(nullptr), rai(nullptr), _is_server(false), _is_connected(false),
                                                _pd(nullptr), _cq(nullptr), _mr(nullptr), _mete_mr(nullptr), _buffer_mr(nullptr),
                                                _send_num(send_num), _io_channel(nullptr), _addr(addr), _buffer_size(buffer_size), _thread_num(thread_num), _lock(nullptr), _running(false), _thread_started(false){
  memset(&_write_mete, 0, sizeof(RdmaWriteMete));
  this->_completion_flag = (bool*)malloc(this->_thread_num * sizeof(bool));
  memset(this->_completion_flag, 0, sizeof(bool) * this->_thread_num);
  this->_lock = new ROCKSDB_NAMESPACE::SpinLock();
}

NOFRdmaNode::~NOFRdmaNode(){
  if (_thread_started) {
    _running = false;
    //pthread_join(_completion_thread, NULL);
  }
  FreeNode();
  if(this->rai){
    rdma_freeaddrinfo(this->rai);
  }
  if(this->cm_id){
    rdma_destroy_id(this->cm_id);
  }
  free(this->_completion_flag);
  delete this->_lock;
}

int NOFRdmaNode::AddrResolvedHandler(){
  int ret = -1;
  struct rdma_cm_id* cm_id = this->cm_id;
  ret = rdma_resolve_route(cm_id, 2000);
  if(ret){
    perror("AddrResolvedHandler: rdma_resolve_route fail");
  }
  return ret;
}

int NOFRdmaNode::RouteResolvedHandler(){
  int ret = -1;
  struct rdma_conn_param conn_param;
  memset(&conn_param, 0, sizeof(struct rdma_conn_param));
  conn_param.initiator_depth = 16;
  conn_param.responder_resources = 16;
  conn_param.retry_count = 3;

  struct ConnectData connect_data;
  memset(&connect_data, 0, sizeof(struct ConnectData));
  connect_data.id = this->id;
  conn_param.private_data = &connect_data;
  conn_param.private_data_len = sizeof(struct ConnectData);
  ret = InitNode();
  if(ret == -1){
    perror("RouteResolvedHandler: init_node fail");
  }
  this->PostReceiveMete();
  struct rdma_cm_id* cm_id = this->cm_id;
  ret = rdma_connect(cm_id, &conn_param);
  if(ret){
    perror("RouteResolvedHandler: rdma_connect fail");
  }
  return ret;
}

int NOFRdmaNode::ConnectRetryHandler(NOFRdmaControlBlock* rdma_block){
  int ret = -1;
  usleep(500000);
  FreeNode();
  rdma_create_id(rdma_block->GetToChannel(), &this->cm_id, this, RDMA_PS_TCP);
  ret = rdma_resolve_addr(this->cm_id, this->rai->ai_src_addr, this->rai->ai_dst_addr, 2000);
  if (ret){
    perror("ConnectRetryHandler: failure getting addr");
    return ret;
  }
  return ret;
}

int NOFRdmaNode::InitNode(){
  struct ibv_qp_init_attr qp_attr;
  memset(&qp_attr, 0, sizeof(struct ibv_qp_init_attr));
  
  this->_pd = ibv_alloc_pd(this->cm_id->verbs);
  if(this->_pd == NULL){
    perror("InitNode: alloc_pd fail");
    return -1;
  }
  this->_io_channel = ibv_create_comp_channel(this->cm_id->verbs);
  this->_cq = ibv_create_cq(this->cm_id->verbs, this->_send_num * 2, this, this->_io_channel, 0);
  if(this->_cq == NULL){
    perror("InitNode: create_cq fail");
    return -1;
  }

  qp_attr.cap.max_send_wr = this->_send_num;
  qp_attr.cap.max_recv_wr = this->_send_num;
  qp_attr.cap.max_recv_sge = 3;
  qp_attr.cap.max_send_sge = 3;

  qp_attr.qp_type = IBV_QPT_RC;
  qp_attr.send_cq = this->_cq;
  qp_attr.recv_cq = this->_cq;
  int ret = rdma_create_qp(this->cm_id, this->_pd, &qp_attr);
  if(this->_buffer_mr){
    ibv_dereg_mr(this->_buffer_mr);
    this->_buffer_mr = nullptr;
  }
  this->_buffer_mr = RdmaBufferMrRegister(this->_pd, (void*)this->_addr, this->_buffer_size, (ibv_access_flags)(IBV_ACCESS_LOCAL_WRITE));
  if(this->_buffer_mr == nullptr){
    perror("InitNode: RdmaBufferMrRegister fail");
  }
  if(ret){
    perror("InitNode: create_qp fail");
  }
  return ret;
}

int NOFRdmaNode::PostReceiveMete(){
  ibv_req_notify_cq(this->_cq, 0);
  struct ibv_recv_wr wr, *bad_wr;
  memset(&wr, 0, sizeof(struct ibv_recv_wr));
  struct ibv_sge sge;
  int ret = -1;
  wr.next = NULL;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.wr_id = (uintptr_t)this;
  memset(&this->_write_mete, 0, sizeof(struct RdmaWriteMete));
  if(this->_mete_mr){
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
  }
  this->_mete_mr = RdmaBufferMrRegister(this->_pd, &this->_write_mete, sizeof(RdmaWriteMete), IBV_ACCESS_LOCAL_WRITE);
  sge.length = this->_mete_mr->length;
  sge.addr = (uint64_t)this->_mete_mr->addr;
  sge.lkey = this->_mete_mr->lkey;
  ret = ibv_post_recv(this->cm_id->qp, &wr, &bad_wr);
  if(ret){
    perror("PostReceiveMete: ibv_post_send failed");
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
    return -1;
  }
  return 0;
}

int NOFRdmaNode::MeteComplete(){
  struct ibv_wc wc;
  int ret = CompleteEventsHandles(this->_io_channel, &wc, 1);
  if(ret < 0){
    perror("MeteComplete: Completion handling failed");
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
    return -1;
  }
  ibv_dereg_mr(this->_mete_mr);
  this->_mete_mr = nullptr;
  return ret;
}

int NOFRdmaNode::WriteComplete(){
  struct ibv_wc wc[MAX_COMPLETION_NUM];
  int ret = this->CompleteEvents(this->_io_channel, wc, MAX_COMPLETION_NUM);
  if(ret < 0){
    perror("MeteComplete: Completion handling failed");
    return -1;
  }
  return ret;
}

int NOFRdmaNode::PostSendMete(void* mr_addr, uint64_t length){
  int ret = -1;
  ibv_req_notify_cq(this->_cq, 0);
  this->_mr = RdmaBufferMrRegister(this->_pd, mr_addr, length, (ibv_access_flags)(IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE));
  if(!this->_mr){
    perror("PostSendMete: Failed to register MR");
    return -1;
  }
  struct ibv_send_wr wr, *bad_wr;
  memset(&wr, 0, sizeof(struct ibv_send_wr));
  struct ibv_sge sge;
  wr.next = NULL;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_SEND;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr_id = (uintptr_t)this;
  struct RdmaWriteMete write_mete;
  memset(&write_mete, 0, sizeof(struct RdmaWriteMete));
  write_mete.length = this->_mr->length;
  write_mete.raddr = (uint64_t)this->_mr->addr;
  write_mete.rkey = this->_mr->rkey;
  this->_mete_mr = RdmaBufferMrRegister(this->_pd, &write_mete, sizeof(RdmaWriteMete), IBV_ACCESS_LOCAL_WRITE);
  sge.length = this->_mete_mr->length;
  sge.addr = (uint64_t)this->_mete_mr->addr;
  sge.lkey = this->_mete_mr->lkey;
  ret = ibv_post_send(this->cm_id->qp, &wr, &bad_wr);
  if(ret){
    perror("PostSendMete: ibv_post_send failed");
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
    return -1;
  }
  struct ibv_wc wc;
  ret = CompleteEventsHandles(this->_io_channel, &wc, 1);
  if(ret < 0){
    perror("PostSendMete: Completion handling failed");
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
    return -1;
  }
  ibv_dereg_mr(this->_mete_mr);
  this->_mete_mr = nullptr;
  return 0;
}

int NOFRdmaNode::PostWrite(const std::string write_string, uint64_t offset, uint64_t thread_id){
  return this->PostWrite((void*)write_string.c_str(), write_string.size(), offset, thread_id);
}

int NOFRdmaNode::PostWrite(void *buffer, uint64_t length, uint64_t offset, uint64_t thread_id){
  if (!_thread_started){
    this->_lock->lock();
    if (!_thread_started){
      _running = true;
      if (pthread_create(&_completion_thread, NULL, &NOFRdmaNode::CompletionThreadFuncWrapper, this) != 0){
        perror("PostWrite: Failed to create completion thread");
        this->_lock->unlock();
        return -1;
      }
      _thread_started = true;
    }
    this->_lock->unlock();
  }
  struct ibv_send_wr wr, *bad_wr;
  int ret = -1;
  if(this->_buffer_mr == nullptr){
    perror("PostWrite: Failed to register MR");
    return -1;
  }
  struct ibv_sge sge;
  sge.addr = (uint64_t)this->_buffer_mr->addr + offset;
  sge.length = length;
  sge.lkey = this->_buffer_mr->lkey;
  memset(&wr, 0, sizeof(struct ibv_send_wr));
  wr.wr_id = thread_id;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_RDMA_WRITE;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = this->_write_mete.raddr + offset;
  wr.wr.rdma.rkey = this->_write_mete.rkey;
  this->_completion_flag[thread_id] = false;

  this->_lock->lock();
  ret = ibv_post_send(this->cm_id->qp, &wr, &bad_wr);
  this->_lock->unlock();

  if(ret){
    return -1;
  }
  return 0;
}

int NOFRdmaNode::PostRead(std::string &read_buffer, uint64_t offset, uint64_t thread_id){
  return this->PostRead((void*)read_buffer.c_str(), read_buffer.size(), offset, thread_id);
}

int NOFRdmaNode::PostRead(void *buffer, uint64_t length, uint64_t offset, uint64_t thread_id){
  if (!_thread_started){
    this->_lock->lock();
    if (!_thread_started){
      _running = true;
      if (pthread_create(&_completion_thread, NULL, &NOFRdmaNode::CompletionThreadFuncWrapper, this) != 0){
        perror("PostWrite: Failed to create completion thread");
        this->_lock->unlock();
        return -1;
      }
      _thread_started = true;
    }
    this->_lock->unlock();
  }
  struct ibv_send_wr wr, *bad_wr;
  int ret = -1;

  struct ibv_mr* read_mr = RdmaBufferMrRegister(this->_pd, buffer, length, (ibv_access_flags)(IBV_ACCESS_LOCAL_WRITE));

  if (!read_mr) {
    perror("PostRead: Failed to register MR");
    return -1;
  }

  struct ibv_sge sge;
  sge.addr = (uint64_t)read_mr->addr;
  sge.length = (uint32_t)read_mr->length;
  sge.lkey = read_mr->lkey;

  memset(&wr, 0, sizeof(struct ibv_send_wr));
  wr.wr_id = thread_id;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_RDMA_READ;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = this->_write_mete.raddr + offset;
  wr.wr.rdma.rkey = this->_write_mete.rkey;

  this->_completion_flag[thread_id] = false;
  this->_lock->lock();
  ret = ibv_post_send(this->cm_id->qp, &wr, &bad_wr);
  this->_lock->unlock();

  if (ret) {
    perror("PostRead: ibv_post_send failed");
    ibv_dereg_mr(read_mr);
    return -1;
  }

  ret = CheckCompletion(thread_id);
  if (!ret) {
    perror("PostRead: Completion handling failed");
    ibv_dereg_mr(read_mr);
    return -1;
  }

  ibv_dereg_mr(read_mr);
  return 0;
}

int NOFRdmaNode::CompleteEvents(ibv_comp_channel *channel, ibv_wc *wc, int max_wc){
  void *context = NULL;
  struct ibv_cq *cq = NULL;
  int ret = -1, total_wc = 0;

  ret = ibv_get_cq_event(channel, &cq, &context);
  if (ret != 0){
    perror("CompleteEventsHandles: fail to get cq_event");
    return -1;
  }

  ret = ibv_req_notify_cq(cq, 0);
  if (ret != 0){
    perror("CompleteEventsHandles: fail to set request notify");
    ibv_ack_cq_events(cq, 1);
    return -1;
  }

  total_wc = 0;
  while (total_wc < max_wc){
    int poll_ret = ibv_poll_cq(cq, max_wc - total_wc, wc + total_wc);
    if (poll_ret < 0) {
      perror("CompleteEventsHandles: poll_cq failed");
      ibv_ack_cq_events(cq, 1);
      return -1;
    } else if (poll_ret == 0) {
      break;
    }
    total_wc += poll_ret;
  }

  for (int i = 0; i < total_wc; ++i){
    if (wc[i].status != IBV_WC_SUCCESS) {
      ibv_ack_cq_events(cq, 1);
      perror("CompleteEventsHandles: wc[i].status != IBV_WC_SUCCESS");
      return -1;
    }
    this->_completion_flag[wc[i].wr_id] = true;
  }

  ibv_ack_cq_events(cq, 1);
  return total_wc;
}

bool NOFRdmaNode::CheckCompletion(uint64_t thread_id){
  while(!this->_completion_flag[thread_id])
  {
    usleep(1);
  }
  return true;
}

void NOFRdmaNode::SetSendNum(int send_num){
  this->_send_num = send_num;
}

void NOFRdmaNode::FreeNode(){
  if(!this->cm_id){
    return;
  }
  if(this->cm_id->qp){
    rdma_destroy_qp(this->cm_id);
    this->cm_id->qp = nullptr;
  }
  if(this->_mr){
    ibv_dereg_mr(this->_mr);
    this->_mr = nullptr;
  }
  if(this->_mete_mr){
    ibv_dereg_mr(this->_mete_mr);
    this->_mete_mr = nullptr;
  }
  if(this->_buffer_mr){
    ibv_dereg_mr(this->_buffer_mr);
    this->_buffer_mr = nullptr;
  }
  if(this->_cq){
    ibv_destroy_cq(this->_cq);
    this->_cq = nullptr;
  }
  if(this->_pd){
    ibv_dealloc_pd(this->_pd);
    this->_pd = nullptr;
  }
  if(this->_io_channel){
    ibv_destroy_comp_channel(this->_io_channel);
    this->_io_channel = nullptr;
  }
}

void *NOFRdmaNode::CompletionThreadFuncWrapper(void *arg){
  NOFRdmaNode* node = static_cast<NOFRdmaNode*>(arg);
  node->CompletionThreadFunc();
  return nullptr;
}

void NOFRdmaNode::CompletionThreadFunc(){
  while (_running) {
    int ret = WriteComplete();
    if (ret < 0) {
        fprintf(stderr, "WriteComplete error in thread\n");
    }
  }
}
