#ifndef RDMA_NODE_H
#define RDMA_NODE_H

#include <pthread.h>
#include "rdma_common.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"

class NOFRdmaControlBlock;

struct RdmaWriteMete{
  uint32_t rkey;
  uint32_t length;
  uint64_t raddr;
};

struct ConnectData{
  uint64_t id;
};

class NOFRdmaNode{
public:
  NOFRdmaNode(int send_num, int id, uint64_t addr, uint64_t buffer_size, uint64_t thread_num);
  ~NOFRdmaNode();
  int AddrResolvedHandler();
  int RouteResolvedHandler();
  int ConnectRetryHandler(NOFRdmaControlBlock* rdma_block);
  int InitNode();
  int PostReceiveMete();
  int MeteComplete();
  int WriteComplete();
  int PostSendMete(void* mr_addr, uint64_t length);
  int PostWrite(const std::string write_string, uint64_t offset, uint64_t thread_id);
  int PostWrite(void* buffer, uint64_t length, uint64_t offset, uint64_t thread_id);
  int PostRead(std::string& read_buffer, uint64_t offset, uint64_t thread_id);
  int PostRead(void* buffer, uint64_t length, uint64_t offset, uint64_t thread_id);
  int CompleteEvents(struct ibv_comp_channel* channel, struct ibv_wc *wc, int max_wc);
  bool CheckCompletion(uint64_t thread_id);
  void SetSendNum(int send_num);
  bool IsConnected(){ return _is_connected; }
  void SetConnected(){ _is_connected = true; }
  void SetDisconnected(){ _is_connected = false; }
  void SetServer(){ _is_server = true; }
  bool IsServer(){ return _is_server; }
  void FreeNode();
  struct ibv_mr* GetMr(){ return _mr; }
  static void* CompletionThreadFuncWrapper(void* arg);
  void CompletionThreadFunc();

  int id;
  struct rdma_cm_id* cm_id;
  struct rdma_addrinfo* rai;

private:
  bool _is_server;
  bool _is_connected;
  struct ibv_pd* _pd;
  struct ibv_cq* _cq;
  struct ibv_mr* _mr;
  struct ibv_mr* _mete_mr;
  struct ibv_mr* _buffer_mr;
  uint64_t _addr;
  uint64_t _buffer_size;
  int _send_num;
  struct RdmaWriteMete _write_mete;
  struct ibv_comp_channel* _io_channel;
  uint64_t _thread_num;
  bool* _completion_flag;
  ROCKSDB_NAMESPACE::SpinLock* _lock;
  pthread_t _completion_thread;
  volatile bool _running;
  bool _thread_started;
};

#endif //RDMA_NODE_H
