#ifndef RDMA_CONTROL_BLOCK_H
#define RDMA_CONTROL_BLOCK_H

#include "rdma_common.h"

class NOFRdmaNode;

class NOFRdmaControlBlock{
public:
  NOFRdmaControlBlock(const std::string ip_string, uint8_t whoami, uint64_t addr, uint64_t buffer_size, bool is_back, uint64_t thread_num);
  ~NOFRdmaControlBlock();
  int FromConnectEvents();
  int ToConnectEvents();
  int RdmaNodeAlloc();
  int HandleEvent(struct rdma_cm_id* cm_id, struct rdma_cm_event* cm_event);
  int ConnectEstablishedHandler(NOFRdmaNode* node, rdma_cm_event* cm_event);
  int ConnectRequestHandler(struct rdma_cm_id* cm_id, struct ConnectData* connect_data);
  int OpenRdmaControlBlock();
  void CloseRdmaControlBlock();
  int SetListenId();
  struct rdma_event_channel* GetToChannel(){ return _to_channel; }
  int SendBufferString(const std::string write_string, uint64_t offset, uint64_t thread_id);
  int ReadBufferString(std::string& read_buffer, uint64_t id, uint64_t thread_id);
  int SendBuffer(void* buffer, uint64_t length, uint64_t offset, uint64_t thread_id);
  int ReadBuffer(void* buffer, uint64_t length, uint64_t offset, uint64_t id, uint64_t thread_id);
  NOFRdmaNode** GetToNode(){ return _to_nodes; }
  NOFRdmaNode** GetFromNode(){ return _from_nodes; }
  bool GetIsToNodesInitFinished(){ return _is_to_nodes_init_finished; }

private:
  struct rdma_event_channel* _from_channel;
  struct rdma_event_channel* _to_channel;
  struct rdma_cm_id* _listen_id;
  NOFRdmaNode** _from_nodes;
  NOFRdmaNode** _to_nodes;
  uint64_t _connects_num;
  int _to_connects_left;
  struct rdma_addrinfo* _listen_rai;
  pthread_t _listen_tid;
  uint64_t _addr;
  uint64_t _buffer_size;
  uint8_t _whoami;
  bool _is_back;
  uint64_t _thread_num;
  bool _is_to_nodes_init_finished;
};

#endif //RDMA_CONTROL_BLOCK_H
