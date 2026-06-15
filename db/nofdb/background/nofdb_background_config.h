#ifndef NOFDB_BACKGROUND_CONFIG_H
#define NOFDB_BACKGROUND_CONFIG_H

#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct NoFDBBackgroundConfig {
  uint32_t worker_count = 0;
  uint32_t expected_max_worker_count = 0;
  uint32_t max_worker_count = 0;
  std::vector<int> worker_core_ids;
  bool require_worker_affinity = true;
  uint32_t io_pool_capacity = 0;
  uint32_t io_read_window_dma_buffer_count = 0;
  uint64_t io_read_window_dma_buffer_size = 0;
  uint32_t io_output_sstable_dma_buffer_count = 0;
  uint64_t io_output_sstable_dma_buffer_size = 0;
  uint64_t io_dma_buffer_alignment = 0;
  uint32_t task_pool_capacity = 0;
  uint32_t commit_queue_capacity = 0;

  static Status FromNoFDBConfig(NoFDBBackgroundConfig* config);
  Status Validate() const;
};

Status NoFDBParseBackgroundCoreList(const char* core_id_str,
                                    std::vector<int>* core_ids);

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_BACKGROUND_CONFIG_H
