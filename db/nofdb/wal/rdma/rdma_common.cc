#include "rdma_common.h"
#include <map>
#include <set>

rdma_event_channel *CreateCmEventChannel(void){
  struct rdma_event_channel *channel;

  channel = rdma_create_event_channel();
  int fd = channel->fd;
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) {
    perror("CreateCmEventChannel: fcntl(F_GETFL) failed");
  }
  if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
    perror("CreateCmEventChannel: fcntl(F_SETFL) failed");
  }
  if (channel == NULL){
    perror("CreateCmEventChannel: can't create cm event channel");
    return NULL;
  }
  return channel;
}

int CompleteEventsHandles(ibv_comp_channel *channel, ibv_wc *wc, int max_wc){
  void *context = NULL;
  struct ibv_cq *cq = NULL;
  int ret = -1, total_wc = 0;
  ret = ibv_get_cq_event(channel, &cq, &context);
  if (ret) {
    perror("CompleteEventsHandles: fail to get cq_event");
    return -1;
  }
  ret = ibv_req_notify_cq(cq, 0);
  if (ret){
    perror("CompleteEventsHandles: fail to set request notify");
    return -1;
  }
  total_wc = 0;
  do {
    ret = ibv_poll_cq(cq, max_wc - total_wc, wc + total_wc);
    if (ret < 0) {
      perror("CompleteEventsHandles: complete_events_handles wrong");
      return -1;
    }
    total_wc += ret;
  }while (total_wc < max_wc);
  for(int i = 0; i < total_wc; i++) {
    if (wc[i].status != IBV_WC_SUCCESS){
      return -1;
    }
    ibv_ack_cq_events(cq, 1);
  }
  return total_wc;
}

ibv_mr* RdmaBufferMrAlloc(ibv_pd *pd, uint32_t size, ibv_access_flags permission){
  if (pd == NULL){
    perror("RdmaBufferMrAllo: The pd is NULL, can't reg mr");
    return NULL;
  }
  void *buf = malloc(size);
  memset(buf, 0, size);
  struct ibv_mr *mr = ibv_reg_mr(pd, buf, size, permission);
  if (mr == NULL){
    perror("RdmaBufferMrAlloc: The mr reg fail");
    return NULL;
  }
  return mr;
}

ibv_mr* RdmaBufferMrRegister(ibv_pd *pd, void *addr, uint32_t size, ibv_access_flags permission){
  if(pd == NULL){
    perror("RdmaBufferMrRegister: The pd is NULL, can't reg mr");
    return NULL;
  }
  struct ibv_mr* mr = ibv_reg_mr(pd, addr, size, permission);
  uint64_t retry_count = 0;
  while(mr == NULL){
    if (retry_count++ > 10) {
      perror("RdmaBufferMrRegister: The mr reg fail, retry count exceeded");
      return NULL;
    }
    perror("RdmaBufferMrRegister: The mr reg fail, reterying...");
    ibv_mr* mr = ibv_reg_mr(pd, addr, size, permission);
  }
  return mr;
}

void RdmaBufferMrFree(ibv_mr *mr){
  if (mr == NULL){
    perror("RdmaBufferMrFree: Can't free NULL mr");
    return;
  }
  free(mr->addr);
  ibv_dereg_mr(mr);
}

int GetAddr(const char *src, const char *dst, const char *port, rdma_addrinfo *hints, rdma_addrinfo **rai){
	struct rdma_addrinfo rai_hints = *hints;
  struct rdma_addrinfo *res;
	int ret;

	if (hints->ai_flags & RAI_PASSIVE){
    return rdma_getaddrinfo(src, port, hints, rai);
  }

	if (src) {
		rai_hints.ai_flags |= RAI_PASSIVE;
		ret = rdma_getaddrinfo(src, NULL, &rai_hints, &res);
		if (ret){
      return ret;
    }
		rai_hints.ai_src_addr = res->ai_src_addr;
		rai_hints.ai_src_len = res->ai_src_len;
		rai_hints.ai_flags &= ~RAI_PASSIVE;
	}

	ret = rdma_getaddrinfo(dst, port, &rai_hints, rai);
	if (src){
    rdma_freeaddrinfo(res);
  }

  return ret;
}

void* ServerConnect(void* arg){
  NOFRdmaControlBlock* rdma_block = (NOFRdmaControlBlock*)arg;
	while(true){
    rdma_block->FromConnectEvents();
    if(rdma_block->GetIsToNodesInitFinished()){
      rdma_block->ToConnectEvents();
    }
    usleep(100);
	}
}

std::string Trim(const std::string& s) {
    auto start = s.find_first_not_of(" \t");
    if (start == std::string::npos) return "";
    
    auto end = s.find_last_not_of(" \t");
    return s.substr(start, end - start + 1);
}

bool IsValidIPv4(const std::string& ip) {
    std::vector<std::string> parts;
    size_t start = 0;
    size_t end;
    int dotCount = 0;

    while ((end = ip.find('.', start)) != std::string::npos) {
        if (dotCount++ >= 3) return false;
        
        std::string part = ip.substr(start, end - start);
        parts.push_back(part);
        start = end + 1;
    }
    parts.push_back(ip.substr(start));

    if (parts.size() != 4) return false;

    for (const auto& part : parts) {
        if (part.empty() || part.size() > 3 || 
            !std::all_of(part.begin(), part.end(), ::isdigit))
            return false;

        int num = std::stoi(part);
        if (num < 0 || num > 255) return false;
        if (part.size() > 1 && part[0] == '0')
            return false;
    }
    return true;
}

std::vector<std::string> ExtractIPs(const std::string& ip_string, uint8_t whoami) {
    std::map<uint8_t, std::string> id_to_ip;
    std::set<uint8_t> all_node_ids;

    const std::string delimiter = "|";
    size_t start = 0;
    size_t end;

    while ((end = ip_string.find(delimiter, start)) != std::string::npos) {
        std::string token = Trim(ip_string.substr(start, end - start));
        if (!token.empty()) {
            size_t comma_pos = token.find(',');
            if (comma_pos == std::string::npos) {
                start = end + delimiter.length();
                continue;
            }

            std::string id_str = Trim(token.substr(0, comma_pos));
            uint8_t node_id = static_cast<uint8_t>(std::stoi(id_str));
            all_node_ids.insert(node_id);

            if (node_id == whoami) {
                start = end + delimiter.length();
                continue;
            }

            std::string params = token.substr(comma_pos + 1);
            size_t pos = 0;
            std::string ip;
            while (pos < params.size()) {
                size_t space_pos = params.find(' ', pos);
                std::string kv = (space_pos == std::string::npos) 
                    ? params.substr(pos) 
                    : params.substr(pos, space_pos - pos);
                
                size_t colon = kv.find(':');
                if (colon != std::string::npos && Trim(kv.substr(0, colon)) == "traddr") {
                    ip = Trim(kv.substr(colon + 1));
                    if (IsValidIPv4(ip)) {
                        break;
                    }
                }
                pos = (space_pos == std::string::npos) ? params.size() : space_pos + 1;
            }

            if (!ip.empty()) {
                id_to_ip[node_id] = ip;
            }
        }
        start = end + delimiter.length();
    }

    std::string last_token = Trim(ip_string.substr(start));
    if (!last_token.empty()) {
        size_t comma_pos = last_token.find(',');
        if (comma_pos != std::string::npos) {
            std::string id_str = Trim(last_token.substr(0, comma_pos));
            uint8_t node_id = static_cast<uint8_t>(std::stoi(id_str));
            all_node_ids.insert(node_id);

            if (node_id != whoami) {
                std::string params = last_token.substr(comma_pos + 1);
                size_t pos = 0;
                std::string ip;
                while (pos < params.size()) {
                    size_t space_pos = params.find(' ', pos);
                    std::string kv = (space_pos == std::string::npos) 
                        ? params.substr(pos) 
                        : params.substr(pos, space_pos - pos);
                    
                    size_t colon = kv.find(':');
                    if (colon != std::string::npos && Trim(kv.substr(0, colon)) == "traddr") {
                        ip = Trim(kv.substr(colon + 1));
                        if (IsValidIPv4(ip)) {
                            break;
                        }
                    }
                    pos = (space_pos == std::string::npos) ? params.size() : space_pos + 1;
                }

                if (!ip.empty()) {
                    id_to_ip[node_id] = ip;
                }
            }
        }
    }

    uint8_t node_num = 0;
    if (!all_node_ids.empty()) {
        node_num = *all_node_ids.rbegin() + 1;
    }

    std::vector<std::string> ips;
    if (node_num > 0) {
        uint8_t start_id = (whoami + 1) % node_num;
        for (uint8_t i = 0; i < node_num - 1; ++i) {
            uint8_t current_id = (start_id + i) % node_num;
            if (current_id == whoami) continue;
            auto it = id_to_ip.find(current_id);
            if (it != id_to_ip.end()) {
                ips.push_back(it->second);
            }
        }
    }

    return ips;
}