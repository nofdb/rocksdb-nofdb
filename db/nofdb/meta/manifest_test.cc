#include "nofdb_manifest.h"
#include "../io/nof_initiator.h"
#include <spdk/string.h>
#include <spdk/env.h>

namespace ROCKSDB_NAMESPACE {
NoFDBManifest* manifest;
uint64_t block_start = 512;
NoFInitiator* g_nof_initiator;
NOFLOG::DeviceInfo deviceinfo;

void init_manifest(NoFClient* nof_client){
  uint64_t blocks_step = NoFDBConfig::manifest_blocks;
  manifest = new NoFDBManifest(deviceinfo, block_start, block_start + blocks_step, nof_client);
  manifest->Ref();
}

Status Write(const std::string& write_string) {
  Status status;
  if (write_string.size() != 0) {
    status = manifest->NewManifest(write_string);
    if (!status.ok()){
        NOFDB_LOG_ERROR("ERROR: Manifest: Failed to write\n");
    }
    status = manifest->SetCurrent();
    if (!status.ok()){
        NOFDB_LOG_ERROR("ERROR: Manifest: Failed to set current\n");
    }
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE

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
  rocksdb::init_manifest(nof_client);
  uint32_t rule;
  std::string s;
  
  while(true){
   std::cin >> rule;
   if(rule == 0){
     std::cin >> s;
     rocksdb::Write(s);
   }else if(rule == 1){
    rocksdb::manifest->Recover();
   }else if(rule == 2){
    std::string now_manifest;
    rocksdb::manifest->ReadManifest(&now_manifest);
    printf("manifest: %s\n", now_manifest.c_str());
   }else{
    break;
   }
  }
  sleep(1);
  rocksdb::g_nof_initiator->shutdown();
  printf("hello world!\n");
  return 0;
}