#ifndef NOFDB_WRITE_KVCACHE_H
#define NOFDB_WRITE_KVCACHE_H

#include <unordered_map>
#include <iostream>
#include <optional>
#include <mutex>
#include <queue>
#include <butil/containers/flat_map.h>

namespace ROCKSDB_NAMESPACE {

#define HOTPOINT_INSERT_HOTHIT_WITHOUT_EVICTION 0
#define HOTPOINT_INSERT_HOTHIT_WITH_EVICTION 1
#define HOTPOINT_INSERT_HOT_WITHOUT_HIT 2
#define HOTPOINT_FIND_VALUE 0
#define HOTPOINT_NOT_FOUND 1
#define HOTPOINT_DELETED 2

#define HOTPOINT_BUFFER_SIZE 2048
//#define HOTPOINT_BUFFER_SIZE 1000000

struct HotPointCacheNode {
  std::string key;
  uint64_t value_addr;
  bool exist_in_hotspot;
  HotPointCacheNode* node_prev;
  HotPointCacheNode* node_next;
  HotPointCacheNode(const std::string& k, const uint64_t& v) 
    : key(k), value_addr(v), exist_in_hotspot(false), 
      node_prev(nullptr), node_next(nullptr) {}
};

struct CacheLockFree {
  void lock() {}
  void unlock() {}
};

struct CacheWithLock {
  std::mutex mtx;
  void lock() { mtx.lock(); }
  void unlock() { mtx.unlock(); }
};

// LRU-K KV Cache
// History: 用于识别热点的底层 LRU (观察缓存)
// Hotspot: 用于维护热点的上层 LRU (热点缓存)
class HotspotKVCache {
public:
  HotspotKVCache(uint64_t history_cap, uint64_t hotspot_cap, uint64_t thread_id) 
    : history_cap(history_cap), hotspot_cap(hotspot_cap),
      history_size(0), hotspot_size(0),
      _thread_id(thread_id)
  {
    // 观察缓存 LRU
    history_head = new HotPointCacheNode("", 0xff);
    history_tail = new HotPointCacheNode("", 0xff);
    history_head->node_next = history_tail;
    history_tail->node_prev = history_head;

    // 热点缓存 LRU
    hotspot_head = new HotPointCacheNode("", 0xff);
    hotspot_tail = new HotPointCacheNode("", 0xff);
    hotspot_head->node_next = hotspot_tail;
    hotspot_tail->node_prev = hotspot_head;
    
    hash_table.init(hotspot_cap+history_cap);  // 记录[所有]数据的 key. 只有热点数据的是记录 [value] 的
  }
  ~HotspotKVCache() {
    clearList(history_head, history_tail);
    delete history_head;
    delete history_tail;
    clearList(hotspot_head, hotspot_tail);
    delete hotspot_head;
    delete hotspot_tail;
  }

  // 检查是否为热点, 并更新
  // key,value 新kv请求; ret_key,ret_value 被淘汰的kv请求
  // ret = 0 不是热点
  // ret = 1 是热点, 没有产生淘汰
  // ret = 2 是热点，产生了淘汰
  int checkAndUpdate(const std::string& key, const std::string& value, std::string& ret_key, std::string& ret_value, NOFRdmaControlBlock* rdma_block, uint64_t buffers_begin) {
    lock_policy.lock();
    auto it = hash_table.seek(key);
    if (it != nullptr) { // CASE 1: 存在,则说明是热点数据
      HotPointCacheNode* node = *it;
      if(node->exist_in_hotspot) { // CASE 1.1: 目前已经在热点层,不会淘汰数据
        if(sizeof(uint64_t) * 2 + key.size() + value.size() >= HOTPOINT_BUFFER_SIZE){
          uint64_t delete_addr = node->value_addr;
          memset((void*)delete_addr, 0, HOTPOINT_BUFFER_SIZE);
          _hotspot_addrs_queue.push(delete_addr);
          removeFromList(node);
          hash_table.erase(node->key);
          delete node;
          lock_policy.unlock();
          return 0;
        }
        *(uint64_t*)(node->value_addr) = key.size();
        *(uint64_t*)(node->value_addr + sizeof(uint64_t)) = value.size();
        memcpy((char*)(node->value_addr + 2 * sizeof(uint64_t)), key.data(), key.size());
        memcpy((char*)(node->value_addr + 2 * sizeof(uint64_t) + key.size()), value.data(), value.size());
        uint64_t value_offset = node->value_addr - buffers_begin;
        rdma_block->SendBuffer((void*)(node->value_addr), HOTPOINT_BUFFER_SIZE, value_offset, _thread_id);
        moveToHead(node); // 更新 LRU
        lock_policy.unlock();
        return 1; // 是热点, 没有产生淘汰
      } else { // CASE 1.2: 目前不在热点层,
        if(sizeof(uint64_t) * 2 + key.size() + value.size() >= HOTPOINT_BUFFER_SIZE){
          lock_policy.unlock();
          return 0;
        }
        removeFromList(node); // 从观察缓存移除
        node->value_addr = _hotspot_addrs_queue.front();
        _hotspot_addrs_queue.pop();
        *(uint64_t*)(node->value_addr) = key.size();
        *(uint64_t*)(node->value_addr + sizeof(uint64_t)) = value.size();
        memcpy((char*)(node->value_addr + 2 * sizeof(uint64_t)), key.data(), key.size());
        memcpy((char*)(node->value_addr + 2 * sizeof(uint64_t) + key.size()), value.data(), value.size());
        uint64_t value_offset = node->value_addr - buffers_begin;
        rdma_block->SendBuffer((void*)(node->value_addr), HOTPOINT_BUFFER_SIZE, value_offset, _thread_id);
        node->exist_in_hotspot = true; // 标记属于热点
        addToHead(node);  // 插入热点缓存
        if (hotspot_size > hotspot_cap - 1) { // 产生了热点淘汰
          HotPointCacheNode* tail = hotspot_tail->node_prev;
          ret_key = tail->key;
          uint64_t ret_addr = tail->value_addr;
          uint64_t ret_key_size = *(uint64_t*)ret_addr;
          uint64_t ret_value_size = *(uint64_t*)(ret_addr + sizeof(uint64_t));
          ret_value = std::string((char*)(ret_addr + 2 * sizeof(uint64_t) + ret_key_size), ret_value_size);
          memset((void*)ret_addr, 0, HOTPOINT_BUFFER_SIZE);
          _hotspot_addrs_queue.push(ret_addr);
          // 从热点缓存淘汰后不会进入观察缓存, 而是直接删除 (缓解 ping-pong 问题)
          removeFromList(tail);
          hash_table.erase(tail->key);
          delete tail;
          lock_policy.unlock();
          return 2; // 是热点, 产生了淘汰
        } else {
          lock_policy.unlock();
          return 1; // 是热点, 没有产生淘汰
        }
      }
    } else { // CASE 2: 不存在,则说明是非热点数据
      HotPointCacheNode* newNode = new HotPointCacheNode(key, 0xff);
      hash_table[key] = newNode;
      addToHead(newNode);
      if (history_size > history_cap - 1) { // 观察缓存溢出
        HotPointCacheNode* tail = history_tail->node_prev;
        removeFromList(tail);
        hash_table.erase(tail->key);
        delete tail;
      }
      lock_policy.unlock();
      return 0; // 不是热点
    }
  }

  // 获取缓存值, 不更新缓存
  // ret = 0, 缓存 Miss
  // ret = 1, 缓存命中
  int get(const std::string& key, std::string& value) {
    lock_policy.lock();
    auto it = hash_table.seek(key);
    if (it == nullptr) {
      lock_policy.unlock();
      return 0; // not found
    }
    HotPointCacheNode* node = *it;
    if (node->exist_in_hotspot) { // 只有位于热点层才命中
      uint64_t value_addr = node->value_addr;
      uint64_t key_size = *(uint64_t*)value_addr;
      uint64_t value_size = *(uint64_t*)(value_addr + sizeof(uint64_t));
      value = std::string((char*)(value_addr + 2 * sizeof(uint64_t) + key_size), value_size);
      lock_policy.unlock();
      return 1;
    } else {
      lock_policy.unlock();
      return 0; 
    }
  }

  void Recover(uint64_t addr_begin, uint64_t is_degraded_service){
    for(uint64_t i = 0; i < hotspot_cap; i++){
      char* addr = reinterpret_cast<char*>(addr_begin + i * HOTPOINT_BUFFER_SIZE);
      if(is_degraded_service){
        uint64_t key_size = *(uint64_t*)addr;
        if(key_size == 0){
          _hotspot_addrs_queue.push((uint64_t)addr);
          continue;
        }
        uint64_t value_size = *(uint64_t*)(addr + sizeof(uint64_t));
        std::string key((char*)(addr + 2 * sizeof(uint64_t)), key_size);
        std::string value((char*)(addr + 2 * sizeof(uint64_t) + key_size), value_size);
        HotPointCacheNode* newNode = new HotPointCacheNode(key, (uint64_t)addr);
        newNode->exist_in_hotspot = true;
        hash_table[key] = newNode;
        addToHead(newNode);
      }else{
        _hotspot_addrs_queue.push((uint64_t)addr);
      }
    }
  }

  bool ExtractOneFromHotspot(std::string& key, std::string& value) {
      lock_policy.lock();
      if (hotspot_size == 0) {
          lock_policy.unlock();
          return false;
      }
      HotPointCacheNode* tail_node = hotspot_tail->node_prev;
      if (tail_node == hotspot_head) {
          lock_policy.unlock();
          return false;
      }
      removeFromList(tail_node);
      hash_table.erase(tail_node->key);
      uint64_t value_addr = tail_node->value_addr;
      uint64_t key_size = *(uint64_t*)value_addr;
      uint64_t value_size = *(uint64_t*)(value_addr + sizeof(uint64_t));
      key = std::string((char*)(value_addr + 2 * sizeof(uint64_t)), key_size);
      value = std::string((char*)(value_addr + 2 * sizeof(uint64_t) + key_size), value_size);
      memset((void*)value_addr, 0, HOTPOINT_BUFFER_SIZE);
      _hotspot_addrs_queue.push(value_addr);
      delete tail_node;
      lock_policy.unlock();
      return true;
  }

private:
  CacheWithLock lock_policy;
  uint64_t _thread_id;

  // KV Cache Hash Table
  butil::FlatMap<std::string, HotPointCacheNode*> hash_table;

  //链表头尾指针
  HotPointCacheNode* history_head, *history_tail;  
  HotPointCacheNode* hotspot_head, *hotspot_tail;  
  const size_t history_cap, hotspot_cap;  
  size_t history_size, hotspot_size;
  std::queue<uint64_t> _hotspot_addrs_queue;

  // 将节点移动到链表头部
  void moveToHead(HotPointCacheNode* node) {
    removeFromList(node);
    addToHead(node);
  }

  // 从链表中移除节点
  void removeFromList(HotPointCacheNode* node) {
    node->node_prev->node_next = node->node_next;
    node->node_next->node_prev = node->node_prev;
    if (node->exist_in_hotspot) --hotspot_size;
    else --history_size;
  }

  // 将节点添加到链表头部
  void addToHead(HotPointCacheNode* node) {
    if (node->exist_in_hotspot) {
      node->node_next = hotspot_head->node_next;
      hotspot_head->node_next->node_prev = node;
      hotspot_head->node_next = node;
      node->node_prev = hotspot_head;
      ++hotspot_size;
    } else { 
      node->node_next = history_head->node_next;
      history_head->node_next->node_prev = node;
      history_head->node_next = node;
      node->node_prev = history_head;
      ++history_size;
    }
  }

  // 清空链表并释放内存
  void clearList(HotPointCacheNode* head, HotPointCacheNode* tail) {
    while (head->node_next != tail) {
      HotPointCacheNode* node = head->node_next;
      removeFromList(node);
      hash_table.erase(node->key);
      delete node;
    }
  }
};

class NoFDBHotPointCache {
public:
    NoFDBHotPointCache(uint32_t thread_num, uint64_t default_l1_cap, uint64_t default_l2_cap, NOFLOG::NOFLogBuffer* buffers, NOFRdmaControlBlock* rdma_block, uint64_t is_degraded_service)
    : _thread_num(thread_num),
      _buffers(buffers),
      _rdma_block(rdma_block),
      _is_degraded_service(is_degraded_service),
      _l1_index(0),
      _l2_index(0){
        _buffers->GetBuffer(&_buffers_begin);
        _cache_n.resize(_thread_num);
        for (uint64_t i = 0; i < _thread_num; ++i) {
            _cache_n[i] = new HotspotKVCache(default_l1_cap, default_l2_cap, i);
            uint64_t addr_begin = reinterpret_cast<uint64_t>(
                static_cast<char*>(_buffers_begin) + HOTPOINT_CACHE_OFFSET +
                i * default_l2_cap * HOTPOINT_BUFFER_SIZE);
            _cache_n[i]->Recover(addr_begin, _is_degraded_service);
        }
    }

    ~NoFDBHotPointCache(){
        for (uint32_t i = 0; i < _thread_num; ++i) {
            delete _cache_n[i];
        }
    }

    int Get(const std::string& key, std::string& value){
        std::size_t hash_val = std::hash<std::string>{}(key) % this->_thread_num;
        int ret = _cache_n[hash_val]->get(key, value);
        if (ret == 0) {
            return HOTPOINT_NOT_FOUND;
        } else {
            if(value == ""){
                return HOTPOINT_DELETED;
            }else{
                return HOTPOINT_FIND_VALUE;
            }
        }
    }

    int InsertCache(const std::string& key, const std::string& value, std::string& ret_key, std::string& ret_value){
        std::size_t hash_val = std::hash<std::string>{}(key) % this->_thread_num;
        int ret = _cache_n[hash_val]->checkAndUpdate(key, value, ret_key, ret_value, this->_rdma_block, (uint64_t)_buffers_begin);
        if (ret == 0) {
            ret = HOTPOINT_INSERT_HOT_WITHOUT_HIT;
        } else if (ret == 1) {
            ret = HOTPOINT_INSERT_HOTHIT_WITHOUT_EVICTION;
        } else if (ret == 2) {
            ret = HOTPOINT_INSERT_HOTHIT_WITH_EVICTION;
        }
        return ret;
    }

    std::pair<std::string, std::string> GetNextHotspotItem() {
        for (uint32_t i = 0; i < _thread_num; i++) {
            std::string key, value;
            if (_cache_n[i]->ExtractOneFromHotspot(key, value)) {
                return { key, value };
            }
        }
        return { "", "" };
    }

private:
    uint32_t _thread_num;
    std::vector<HotspotKVCache*> _cache_n;
    NOFLOG::NOFLogBuffer* _buffers;
    void* _buffers_begin;
    NOFRdmaControlBlock* _rdma_block;
    uint64_t _is_degraded_service;
    uint64_t _l1_index;
    uint64_t _l2_index;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_WRITE_KVCACHE_H
