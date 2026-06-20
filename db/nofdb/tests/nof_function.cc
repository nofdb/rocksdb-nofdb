#include "../io/nof_client.h"
#include "../io/nof_initiator.h"
#include <spdk/string.h>
#include <spdk/env.h>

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
  rc = nof_client->prepare_local_io(2);
  if (rc != 0) {
    fprintf(stderr, "Unable to prepare local nof io\n");
    return rc;
  }

  NoFSubmitCheckOp write_op;
  NoFIOHandle write_handle;
  rc = nof_client->submit_prepared_local_replicated_write(
      &write_op, 0, alligned_size, buffer, &write_handle,
      NoFIOEngineSource::User);
  if (rc != 0) {
    fprintf(stderr, "Unable to submit local replicated write\n");
    return rc;
  }
  while (nof_client->check_local_completion(write_handle) ==
         NoFIOCompletionStatus::InProgress) {
    nof_client->poll_local_completions(0);
  }
  nof_client->reap_prepared_local_io(&write_handle);

  memset(buffer, 0, alligned_size);

  NoFSubmitCheckOp read_op;
  NoFIOHandle read_handle;
  rc = nof_client->submit_prepared_local_read(
      &read_op, 0, alligned_size, buffer, &read_handle,
      NoFIOEngineSource::User);
  if (rc != 0) {
    fprintf(stderr, "Unable to submit local read\n");
    return rc;
  }
  while (nof_client->check_local_completion(read_handle) ==
         NoFIOCompletionStatus::InProgress) {
    nof_client->poll_local_completions(0);
  }
  nof_client->reap_prepared_local_io(&read_handle);
  for(uint64_t i = 0; i < alligned_size; i++){
    printf("%c", ((char*)buffer)[i]);
  }
  //---------------------------TEST---------------------------------

  return 0;
}
