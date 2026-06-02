#include "rdma_control_block.h"

NOFRdmaControlBlock::NOFRdmaControlBlock(const std::string ip_string, uint8_t whoami, uint64_t addr, uint64_t buffer_size, bool is_back, uint64_t thread_num): _listen_id(nullptr), _from_nodes(nullptr), _to_nodes(nullptr),
                                                                                          _to_connects_left(0), _listen_rai(nullptr), _listen_tid(0), _addr(addr), _buffer_size(buffer_size), _whoami(whoami), _is_back(is_back),
                                                                                          _thread_num(thread_num), _is_to_nodes_init_finished(false){
  this->_from_channel = CreateCmEventChannel();
  this->_to_channel = CreateCmEventChannel();
  std::vector<std::string> valid_ips = ExtractIPs(ip_string, whoami);
  this->_connects_num = valid_ips.size();
  RdmaNodeAlloc();
  for(uint64_t i = 0; i < _connects_num; i++){
    struct rdma_addrinfo hints;
    memset(&hints, 0, sizeof(struct rdma_addrinfo));
    printf("get addr_%d, ip_%s\n", i, valid_ips[i].c_str());
    int ret = GetAddr(nullptr, valid_ips[i].c_str(), RDMA_PORT, &hints, &this->_to_nodes[i]->rai);
    if (ret){
      perror("NOFRdmaControlBlock: GetAddr fail");
    }
  }
}

NOFRdmaControlBlock::~NOFRdmaControlBlock(){
  CloseRdmaControlBlock();
}

int NOFRdmaControlBlock::FromConnectEvents(){
  struct rdma_cm_event *event;
  int ret = 0;
  while (!ret){
    ret = rdma_get_cm_event(this->_from_channel, &event);
    if (!ret){
        HandleEvent(event->id, event);
        if(event->event != RDMA_CM_EVENT_DISCONNECTED){
            rdma_ack_cm_event(event);
        }
    }
  }
  return ret;
}

int NOFRdmaControlBlock::ToConnectEvents(){
  struct rdma_cm_event *event;
  int ret = 0;
  while (!ret){
    ret = rdma_get_cm_event(this->_to_channel, &event);
    if (!ret){
        HandleEvent(event->id, event);
        if(event->event != RDMA_CM_EVENT_DISCONNECTED){
            rdma_ack_cm_event(event);
        }
    }
  }
  return ret;
}

int NOFRdmaControlBlock::RdmaNodeAlloc(){
  int ret;
  int nodes_size = sizeof(NOFRdmaNode*) * this->_connects_num;
  this->_from_nodes = (NOFRdmaNode**)malloc(nodes_size);
  this->_to_nodes = (NOFRdmaNode**)malloc(nodes_size);
  if (!this->_from_nodes || !this->_to_nodes){
    perror("RdmaNodeAlloc: Fail to alloc rdma node");
    return -1;
  }
  memset(this->_from_nodes, 0, nodes_size);
  memset(this->_to_nodes, 0, nodes_size);
  for(uint64_t i = 0; i < this->_connects_num; i++){
    this->_to_nodes[i] = new NOFRdmaNode(MAX_SEND_NUM, i, this->_addr, this->_buffer_size, _thread_num);
    ret = rdma_create_id(this->_to_channel, &this->_to_nodes[i]->cm_id, this->_to_nodes[i], RDMA_PS_TCP);
  }
  return ret;
}

int NOFRdmaControlBlock::HandleEvent(rdma_cm_id *cm_id, rdma_cm_event *cm_event){
  int ret = -1;
  int id;
  switch(cm_event->event){
    case RDMA_CM_EVENT_ADDR_RESOLVED:
      ret = ((NOFRdmaNode*)(cm_id->context))->AddrResolvedHandler();
      break;
    case RDMA_CM_EVENT_ROUTE_RESOLVED:
      ret = ((NOFRdmaNode*)(cm_id->context))->RouteResolvedHandler();
      break;
    case RDMA_CM_EVENT_ESTABLISHED:
      ret = this->ConnectEstablishedHandler((NOFRdmaNode*)(cm_id->context), cm_event);
      break;
    case RDMA_CM_EVENT_CONNECT_REQUEST:
      ret = this->ConnectRequestHandler(cm_id, (struct ConnectData*)cm_event->param.conn.private_data);
      break;
    case RDMA_CM_EVENT_DISCONNECTED:
      printf("INFO: Disconnect id_%d, is_server_%d\n", ((NOFRdmaNode*)cm_id->context)->id, ((NOFRdmaNode*)cm_id->context)->IsServer());
      rdma_ack_cm_event(cm_event);
      id = ((NOFRdmaNode*)(cm_id->context))->id;
      if(!((NOFRdmaNode*)(cm_id->context))->IsServer()){
        this->_to_nodes[id]->SetDisconnected();
      }else{
        this->_from_nodes[id] = nullptr;
        delete (NOFRdmaNode*)(cm_id->context);
      }
      break;
    case RDMA_CM_EVENT_REJECTED:
      ret = ((NOFRdmaNode*)(cm_id->context))->ConnectRetryHandler(this);
      break;
    case RDMA_CM_EVENT_ADDR_ERROR:
    case RDMA_CM_EVENT_ROUTE_ERROR:
    case RDMA_CM_EVENT_CONNECT_ERROR:
      ret = cm_event->status;
      break;
    default:
      break;
  }
  return ret;
}

int NOFRdmaControlBlock::ConnectEstablishedHandler(NOFRdmaNode *node, rdma_cm_event *cm_event){
  node->SetConnected();
  if(!node->IsServer()){
    node->MeteComplete();
    this->_to_connects_left--;
  }
  return 0;
}

int NOFRdmaControlBlock::ConnectRequestHandler(rdma_cm_id *cm_id, struct ConnectData* connect_data){
  NOFRdmaNode* node;
  struct rdma_conn_param conn_param;
  memset(&conn_param, 0, sizeof(struct rdma_conn_param));

  uint64_t from_id = connect_data->id;
  if(this->_from_nodes[from_id]){
    delete (NOFRdmaNode*)(this->_from_nodes[from_id]);
    this->_from_nodes[from_id] = nullptr;
  }
  this->_from_nodes[from_id] = new NOFRdmaNode(MAX_SEND_NUM, from_id, this->_addr, this->_buffer_size, _thread_num);
  this->_from_nodes[from_id]->SetServer();

  node = this->_from_nodes[from_id];
  node->cm_id = cm_id;
  cm_id->context = node;
  node->id = from_id;
  int ret = node->InitNode();

  if(ret == -1){
    perror("ConnectRequestHandler: init_node fail");
    return -1;
  }

  conn_param.initiator_depth = 16;
  conn_param.responder_resources = 16;
  ret = rdma_accept(cm_id, &conn_param);
  if(ret){
    perror("ConnectRequestHandler: rdma_accept fail");
    return -1;
  }
  node->PostSendMete((void*)((uint64_t)MMAP_ADDR_BEGIN + node->id * MMAP_WALK), this->_buffer_size);
  return 0;
}

int NOFRdmaControlBlock::OpenRdmaControlBlock(){
  int ret = -1;
  if(!_is_back){
    ret = SetListenId();
    if(ret){
      perror("OpenRdmaControlBlock: SetListenId fail");
    }
    pthread_create(&this->_listen_tid, NULL, ServerConnect, this);

    void* mmap_addr = nullptr;
    uint64_t length = 0;
    for(uint64_t i = 0; i < this->_connects_num; i++){
      mmap_addr = (void*)((uint64_t)MMAP_ADDR_BEGIN + (uint64_t)MMAP_WALK * i);
      length = this->_buffer_size;

      int prot = PROT_READ | PROT_WRITE;
      int flags = MAP_FIXED | MAP_PRIVATE | MAP_ANONYMOUS;
      int fd = -1;
      off_t offset = 0;
      
      void *result = mmap(mmap_addr, length, prot, flags, fd, offset);
      memset(mmap_addr, 0, length);

      if (result == MAP_FAILED) {
        perror("OpenRdmaControlBlock: mmap failed");
        return -1;
      } else if (result != mmap_addr) {
        perror("OpenRdmaControlBlock: Mapping to unintended addresses");
        munmap(result, length);
        return -1;
      }
    }
  }

  for(uint64_t i = 0; i < this->_connects_num; i++){
    ret = rdma_resolve_addr(this->_to_nodes[i]->cm_id, this->_to_nodes[i]->rai->ai_src_addr,
                            this->_to_nodes[i]->rai->ai_dst_addr, 2000);
		if (ret){
			perror("OpenRdmaControlBlock: failure getting addr");
			return ret;
		}
    this->_to_connects_left++;
  }
  while(this->_to_connects_left > 0){
    ToConnectEvents();
  }
  this->_is_to_nodes_init_finished = true;
  return ret;
}

void NOFRdmaControlBlock::CloseRdmaControlBlock(){
  for (uint64_t i = 0; i < this->_connects_num; i++){
    NOFRdmaNode* temp_to_free = _from_nodes[i];
    if(temp_to_free != nullptr){
      delete temp_to_free;
    }
    temp_to_free = _to_nodes[i];
    if(temp_to_free != nullptr){
      delete temp_to_free;
    }
  }
  free(this->_from_nodes);
  free(this->_to_nodes);

  // rdma_destroy_event_channel(this->_from_channel);
  // rdma_destroy_event_channel(this->_to_channel);
  if (this->_listen_rai){
    rdma_freeaddrinfo(this->_listen_rai);
  }
  rdma_destroy_id(this->_listen_id);
  this->_listen_id = nullptr;

  void* mmap_addr = nullptr;
  uint64_t length = 0;
  for(uint64_t i = 0; i < this->_connects_num; i++){
    mmap_addr = (void*)((uint64_t)MMAP_ADDR_BEGIN + (uint64_t)MMAP_WALK * i);
    length = this->_buffer_size;
    if (munmap(mmap_addr, length) == -1) {
        perror("CloseRdmaControlBlock: munmap failed");
    }
  }
}

int NOFRdmaControlBlock::SetListenId(){
  int ret = 0;
  ret = rdma_create_id(this->_from_channel, &this->_listen_id, this, RDMA_PS_TCP);
  if (ret){
    perror("SetListenId: listen request failed");
    return ret;
  }
  struct rdma_addrinfo hints;
  memset(&hints, 0, sizeof(struct rdma_addrinfo));
  hints.ai_flags |= RAI_PASSIVE;
  ret = GetAddr(nullptr, nullptr, RDMA_PORT, &hints, &this->_listen_rai);
  if (ret){
    perror("SetListenId: GetAddr fail");
    return -1;
  }
  ret = rdma_bind_addr(this->_listen_id, this->_listen_rai->ai_src_addr);
  if (ret){
    perror("SetListenId: bind address failed");
    return -1;
  }
  ret = rdma_listen(this->_listen_id, LISTEN_BACKLOG);
  if (ret){
    perror("SetListenId: failure trying to listen");
    return -1;
  }
  return ret;
}

int NOFRdmaControlBlock::SendBufferString(const std::string write_string, uint64_t offset, uint64_t thread_id){
  int ret = -1;
  if(offset < 0 || offset > this->_buffer_size){
    perror("SendBufferString: offset is out of buffer");
    return ret;
  }
  for(uint64_t i = 0; i < this->_connects_num; i++){
    if(this->_to_nodes[i]->IsConnected()){
      ret = this->_to_nodes[i]->PostWrite(write_string, offset, thread_id);
      if(ret){
        perror("SendBufferString: PostWrite fail");
        return ret;
      }
    }
  }
  return ret;
}

int NOFRdmaControlBlock::ReadBufferString(std::string& read_buffer, uint64_t id, uint64_t thread_id){
  if(id < 0 || id >= this->_connects_num){
    perror("ReadBufferString: id is out of _connects_num");
    return -1;
  }
  if(this->_to_nodes[id]->IsConnected()){
    return this->_to_nodes[id]->PostRead(read_buffer, 0, thread_id);
  }else{
    perror("ReadBufferString: id down");
    return -1;
  }
}

int NOFRdmaControlBlock::SendBuffer(void *buffer, uint64_t length, uint64_t offset, uint64_t thread_id){
  int ret = -1;
  if(offset < 0 || offset > this->_buffer_size){
    perror("SendBufferString: offset is out of buffer");
    return ret;
  }
  for(uint64_t i = 0; i < this->_connects_num; i++){
    if(this->_to_nodes[i]->IsConnected()){
      ret = this->_to_nodes[i]->PostWrite(buffer, length, offset, thread_id);
      if(ret){
        return ret;
      }
    }
  }
  for(uint64_t i = 0; i < this->_connects_num; i++){
    if(this->_to_nodes[i]->IsConnected()){
      ret = this->_to_nodes[i]->CheckCompletion(thread_id);
      if(!ret){
        perror("SendBufferString: PostWrite get completion fail");
        return ret;
      }
    }
  }
  return ret;
}

int NOFRdmaControlBlock::ReadBuffer(void *buffer, uint64_t length, uint64_t offset, uint64_t id, uint64_t thread_id){
  if(id < 0 || id >= this->_connects_num){
    perror("ReadBufferString: id is out of _connects_num");
    return -1;
  }
  if(this->_to_nodes[id]->IsConnected()){
    return this->_to_nodes[id]->PostRead(buffer, length, offset, thread_id);
  }else{
    perror("ReadBufferString: id down");
    return -1;
  }
}

