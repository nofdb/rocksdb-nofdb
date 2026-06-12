#include "../io/nof_client.h"
#include "../io/nof_initiator.h"
#include <atomic>
#include <spdk/string.h>
#include <spdk/env.h>

typedef struct{
   std::atomic<bool> finished;
   uint64_t error_code;
} LogOperationCompletion;

void LogCompleteFunction(void* ctx, NoFOpAck ack) {
  LogOperationCompletion* completion = (LogOperationCompletion*)ctx;
  completion->finished.store(true, std::memory_order_release);
}

int main()
{
  int rc = -1;
  
  NoFInitiator* g_nof_initiator = NoFInitiator::get_instance();
  rc = g_nof_initiator->init(0);
  if (rc < 0) {
      fprintf(stderr, "Unable to init nof initiator\n");
      return rc;
  }
  NoFClient* nof_client = new NoFClient(0);

  //---------------------------TEST---------------------------------
  std::cout<<"block size:"<<g_nof_initiator->get_block_size() <<std::endl;

  void* buffer = spdk_dma_zmalloc(4096, g_nof_initiator->get_block_size(), nullptr);
  uint64_t alligned_size = (4096 + g_nof_initiator->get_block_size() - 1) / g_nof_initiator->get_block_size() * g_nof_initiator->get_block_size();
  memset(buffer, 0, alligned_size);
  for(int i = 0; i < alligned_size; i++){
    ((char*)buffer)[i] = 'a';
  }
  ((char*)buffer)[alligned_size - 1] = '\0';
  printf("%s\n", (char*)buffer);
  LogOperationCompletion completion;
  completion.finished = false;
  completion.error_code = 0;
  nof_client->submit_background_replicated_write(0, alligned_size, buffer,
                                                 LogCompleteFunction,
                                                 &completion);
  while(!completion.finished.load(std::memory_order_acquire)){
  }
  memset(buffer, 0, alligned_size);
  completion.finished = false;
  completion.error_code = 0;
  nof_client->submit_background_read(0, alligned_size, buffer,
                                     LogCompleteFunction, &completion);
  while(!completion.finished.load(std::memory_order_acquire)){
  }
  for(uint64_t i = 0; i < alligned_size; i++){
    printf("%c", ((char*)buffer)[i]);
  }
  //---------------------------TEST---------------------------------

  return 0;
}
