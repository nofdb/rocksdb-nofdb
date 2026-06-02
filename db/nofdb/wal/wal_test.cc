//该测试代码只用作测试wal功能，需要对nofdb代码做出一定修改以屏蔽memtable的影响
#include "nofdb_wal_manager.h"
#include "rocksdb/rocksdb_namespace.h"
#include "../io/nof_initiator.h"
#include <spdk/string.h>
#include <spdk/env.h>

namespace ROCKSDB_NAMESPACE {

NoFDBWALManager<NoFDBConfig::wal_manager_count>* wal_man_;
std::array<NoFDBWAL*, NoFDBConfig::nofdb_thread_num> wal_;
uint64_t block_start = 512;
NoFInitiator* g_nof_initiator;
NOFLOG::DeviceInfo deviceinfo;

class SpinLockTest {
  std::atomic<bool> locked{false};

public:
  void lock() {
      bool expected = false;
      while (!locked.compare_exchange_weak(expected, true, 
             std::memory_order_acquire, std::memory_order_relaxed)) {
          expected = false; // 重置期望值
      }
  }

  void unlock() {
      locked.store(false, std::memory_order_release);
  }
};

SpinLockTest spinlock;
uint64_t sequence = 0;

void init_wal(NoFClient* nof_client){
  uint64_t blocks_step = NoFDBConfig::wal_count * NoFDBConfig::blocks_foreach_wal;
  wal_man_ = new NoFDBWALManager<NoFDBConfig::wal_manager_count>(deviceinfo, block_start, block_start + blocks_step, nof_client, NoFDBConfig::nofdb_thread_num, 0);
  wal_man_->Ref();
  for (size_t i = 0; i < NoFDBConfig::nofdb_thread_num; i++) {
      wal_[i] = wal_man_->GetCurrentWAL();
  }
}

Status MakeRoomForWrite(size_t size, uint64_t thread_id) {
  Status status;
  uint64_t before;
  while (true) {
    if (wal_[thread_id]->SpaceLeft(size, thread_id)) {
      break;
    }else if (!wal_man_->WALAvailable()) {
      NOFDB_LOG_DEBUG("DEBUG: out of WALs\n");
    } else {
      status = wal_man_->NewWAL(wal_[thread_id], &wal_[thread_id], thread_id);
      if (!status.ok()) {
        NOFDB_LOG_ERROR("ERROR: Can not create WAL\n");
      }
    }
  }
  return Status::OK();
}

Status Write(const WriteOptions& options, const std::string& write_string, uint64_t thread_id) {
  Status status;

  status = MakeRoomForWrite(write_string.size(), thread_id);
  if (status.ok() && write_string.size() != 0) {
      spinlock.lock();
      uint64_t sequence_now = sequence++;
      spinlock.unlock();
      if (options.sync) {
          status = wal_[thread_id]->Append(Slice(write_string.c_str(), write_string.size()), thread_id, sequence_now, true);
      } else {
          status = wal_[thread_id]->Append(Slice(write_string.c_str(), write_string.size()), thread_id, sequence_now, false);
      }
      if (!status.ok()){
          NOFDB_LOG_ERROR("ERROR: WAL append error\n");
      }
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE

// typedef void (*complete_function)(void* ctx, NoFOpAck ack);

// typedef struct{
//    bool finished;
//    uint64_t error_code;
// } LogOperationCompletion;

// void LogCompleteFunction(void* ctx, NoFOpAck ack) {
//   LogOperationCompletion* completion = (LogOperationCompletion*)ctx;
//   completion->finished = true;
// }

int main(int argc, char** argv){
  int rc = -1;
  rocksdb::g_nof_initiator = NoFInitiator::get_instance();
  rc = rocksdb::g_nof_initiator->init(0);
  if (rc < 0) {
      fprintf(stderr, "Unable to init nof initiator\n");
      return rc;
  }
  rocksdb::deviceinfo.lba_cap = rocksdb::g_nof_initiator->get_block_num();
  rocksdb::deviceinfo.max_lba =  rocksdb::g_nof_initiator->get_block_num();
  rocksdb::deviceinfo.min_lba = 0;
  rocksdb::deviceinfo.lba_size = rocksdb::g_nof_initiator->get_block_size();
  rocksdb::deviceinfo.max_size_for_single_append = rocksdb::g_nof_initiator->max_xfer_size();

  NoFClient* nof_client = new NoFClient(0);
  rocksdb::init_wal(nof_client);
  struct rocksdb::WriteOptions options;
  options.sync = false;
  uint32_t rule;
  std::string s;

  // //---------------------------TEST---------------------------------
  // printf("block_num: %lu\n", rocksdb::g_nof_initiator->get_block_num());
  // printf("block_size: %lu\n", rocksdb::g_nof_initiator->get_block_size());
  // void* buffer = spdk_dma_zmalloc(1024, rocksdb::g_nof_initiator->get_block_size(), nullptr);
  // uint64_t alligned_size = (1024 + rocksdb::g_nof_initiator->get_block_size() - 1) / rocksdb::g_nof_initiator->get_block_size() * rocksdb::g_nof_initiator->get_block_size();
  // memset(buffer, 0, alligned_size);
  // for(int i = 0; i < alligned_size; i++){
  //   ((char*)buffer)[i] = 'a';
  // }
  // ((char*)buffer)[alligned_size - 1] = '\0';
  // printf("%s\n", (char*)buffer);
  // LogOperationCompletion completion;
  // completion.finished = false;
  // completion.error_code = 0;
  // nof_client->write(512, alligned_size - 512, buffer, LogCompleteFunction, &completion);
  // while(!completion.finished){
  //   usleep(100);
  // }
  // memset(buffer, 0, alligned_size);
  // completion.finished = false;
  // completion.error_code = 0;
  // nof_client->read(0, alligned_size, buffer, LogCompleteFunction, &completion);
  // while(!completion.finished){
  //   usleep(100);
  // }
  // for(uint64_t i = 512; i < alligned_size; i++){
  //   printf("%c", ((char*)buffer)[i]);
  // }
  // printf("\n");
  // printf("direct_printf: %s\n", (char*)buffer + 512);
  // spdk_dma_free(buffer);
  // //---------------------------TEST---------------------------------


  std::vector<std::thread> threads;
  for (int i = 0; i < 1000 ; ++i) {
      threads.emplace_back(rocksdb::Write, options, "a", i % rocksdb::NoFDBConfig::nofdb_thread_num);
  }

  for (auto& t : threads) {
      t.join();
  }

  while(true){
   std::cin >> rule;
   if(rule == 0){
     std::cin >> s;
     rocksdb::Write(options, s, 1);
   }else if(rule == 1){
     rocksdb::wal_[1]->Replay(nullptr, nullptr);
   }else if(rule == 2){
     rocksdb::wal_[1]->Recover();
   }else{
     break;
   }
  }
  sleep(1);
  rocksdb::g_nof_initiator->shutdown();
  printf("hello world!\n");
  return 0;
}