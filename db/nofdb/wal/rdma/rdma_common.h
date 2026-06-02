#ifndef RDMA_COMMON_H
#define RDMA_COMMON_H

#include <cstdint>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <getopt.h>
#include <assert.h>
#include <pthread.h>
#include <string>
#include <sys/mman.h>
#include <stdio.h>
#include <unistd.h>
#include <netdb.h>
#include <fcntl.h>
#include <vector>
#include <algorithm>
#include <cctype>
#include <iostream>
#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>

class NOFRdmaNode;
class NOFRdmaControlBlock;

#include "rdma_control_block.h"
#include "rdma_node.h"

#define RDMA_PORT "6666"

#define LISTEN_BACKLOG 8
#define MMAP_ADDR_BEGIN 0X80000000000
// #define MMAP_WALK 0X80000000
// #define HOTPOINT_CACHE_OFFSET 0X10000000
#define MMAP_WALK 0X10000000
#define HOTPOINT_CACHE_OFFSET 0X5000000
#define MAX_SEND_NUM 2048
#define MAX_COMPLETION_NUM 256

struct rdma_event_channel* CreateCmEventChannel(void);
int CompleteEventsHandles(struct ibv_comp_channel* channel, struct ibv_wc *wc, int max_wc);
struct ibv_mr* RdmaBufferMrAlloc(struct ibv_pd* pd, uint32_t size, enum ibv_access_flags permission);
struct ibv_mr* RdmaBufferMrRegister(struct ibv_pd* pd, void* addr, uint32_t size, enum ibv_access_flags permission);
void RdmaBufferMrFree(struct ibv_mr* mr);
int GetAddr(const char *src, const char *dst, const char *port, struct rdma_addrinfo *hints, struct rdma_addrinfo **rai);
void* ServerConnect(void* arg);
std::string Trim(const std::string& s);
bool IsValidIPv4(const std::string& ip);
std::vector<std::string> ExtractIPs(const std::string& ip_string, uint8_t whoami);

#endif //RDMA_COMMON_H
