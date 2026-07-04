#include "db/nofdb/background/nofdb_background_config.h"

#include <cerrno>
#include <cctype>
#include <cstdlib>
#include <limits>
#include <set>
#include <string>
#include <utility>

#include "db/nofdb/nofdb_config_default.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool IsCoreDelimiter(char c) {
  return std::isspace(static_cast<unsigned char>(c)) || c == ',' || c == ';';
}

Status ParseBackgroundWorkerCountEnv(const char* raw, uint32_t* value) {
  if (value == nullptr) {
    return Status::InvalidArgument("NoFDB background worker count output is null");
  }
  if (raw == nullptr || raw[0] == '\0') {
    return Status::OK();
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long parsed = std::strtoul(raw, &end, 10);
  if (raw == end || *end != '\0' || errno != 0 || parsed == 0 ||
      parsed > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument(
        "invalid NOFDB_BACKGROUND_WORKER_COUNT value");
  }
  *value = static_cast<uint32_t>(parsed);
  return Status::OK();
}

}  // namespace

Status NoFDBParseBackgroundCoreList(const char* core_id_str,
                                    std::vector<int>* core_ids) {
  if (core_ids == nullptr) {
    return Status::InvalidArgument("NoFDB background core output is null");
  }
  core_ids->clear();
  if (core_id_str == nullptr) {
    return Status::InvalidArgument("NoFDB background core list is null");
  }

  const char* p = core_id_str;
  std::set<int> seen;
  while (*p != '\0') {
    while (*p != '\0' && IsCoreDelimiter(*p)) {
      ++p;
    }
    if (*p == '\0') {
      break;
    }

    errno = 0;
    char* end = nullptr;
    const long parsed = std::strtol(p, &end, 10);
    if (p == end) {
      return Status::InvalidArgument("invalid NoFDB background core list");
    }
    if (errno != 0 || parsed < 0 ||
        parsed > std::numeric_limits<int>::max()) {
      return Status::InvalidArgument("invalid NoFDB background core id");
    }

    const int core_id = static_cast<int>(parsed);
    if (!seen.insert(core_id).second) {
      return Status::InvalidArgument("duplicate NoFDB background core id");
    }
    core_ids->push_back(core_id);

    p = end;
    if (*p != '\0' && !IsCoreDelimiter(*p)) {
      return Status::InvalidArgument("invalid NoFDB background core separator");
    }
  }

  if (core_ids->empty()) {
    return Status::InvalidArgument("NoFDB background core list is empty");
  }
  return Status::OK();
}

Status NoFDBBackgroundConfig::FromNoFDBConfig(
    NoFDBBackgroundConfig* config) {
  if (config == nullptr) {
    return Status::InvalidArgument("NoFDB background config output is null");
  }

  NoFDBBackgroundConfig parsed;
  parsed.worker_count = NoFDBConfig::background_polling_worker_count;
  parsed.expected_max_worker_count =
      NoFDBConfig::background_polling_expected_max_worker_count;
  parsed.max_worker_count = NoFDBConfig::background_polling_max_worker_count;
  parsed.require_worker_affinity =
      NoFDBConfig::background_polling_require_worker_affinity;
  parsed.io_pool_capacity = NoFDBConfig::background_io_pool_capacity;
  parsed.io_read_window_dma_buffer_count =
      NoFDBConfig::background_read_window_dma_buffer_count;
  parsed.io_read_window_dma_buffer_size =
      NoFDBConfig::background_read_window_dma_buffer_size;
  parsed.io_output_sstable_dma_buffer_count =
      NoFDBConfig::background_output_sstable_dma_buffer_count;
  parsed.io_output_sstable_dma_buffer_size =
      NoFDBConfig::background_output_sstable_dma_buffer_size;
  parsed.io_dma_buffer_alignment =
      NoFDBConfig::background_io_dma_buffer_alignment;
  parsed.task_pool_capacity = NoFDBConfig::background_task_pool_capacity;
  parsed.commit_queue_capacity = NoFDBConfig::background_commit_queue_capacity;

  Status s =
      ParseBackgroundWorkerCountEnv(std::getenv("NOFDB_BACKGROUND_WORKER_COUNT"),
                                    &parsed.worker_count);
  if (!s.ok()) {
    return s;
  }

  const char* core_id_str = std::getenv("NOFDB_BACKGROUND_CORE_IDS");
  if (core_id_str == nullptr || core_id_str[0] == '\0') {
    core_id_str = NoFDBConfig::background_polling_worker_core_id_str;
  }
  s = NoFDBParseBackgroundCoreList(core_id_str, &parsed.worker_core_ids);
  if (!s.ok()) {
    return s;
  }

  s = parsed.Validate();
  if (!s.ok()) {
    return s;
  }
  parsed.worker_core_ids.resize(parsed.worker_count);

  *config = std::move(parsed);
  return Status::OK();
}

Status NoFDBBackgroundConfig::Validate() const {
  if (worker_count == 0) {
    return Status::InvalidArgument("NoFDB background worker count is zero");
  }
  if (max_worker_count == 0) {
    return Status::InvalidArgument("NoFDB background max worker count is zero");
  }
  if (worker_count > max_worker_count) {
    return Status::InvalidArgument(
        "NoFDB background worker count exceeds configured maximum");
  }
  if (expected_max_worker_count > max_worker_count) {
    return Status::InvalidArgument(
        "NoFDB background expected worker count exceeds hard maximum");
  }
  if (worker_core_ids.size() < worker_count) {
    return Status::InvalidArgument(
        "NoFDB background worker cores must cover worker count");
  }
  if (worker_core_ids.size() > max_worker_count) {
    return Status::InvalidArgument(
        "NoFDB background worker cores exceed hard maximum");
  }
  if (io_pool_capacity == 0) {
    return Status::InvalidArgument("NoFDB background I/O pool is empty");
  }
  if (io_read_window_dma_buffer_count == 0) {
    return Status::InvalidArgument(
        "NoFDB background read-window DMA pool is empty");
  }
  if (io_output_sstable_dma_buffer_count == 0) {
    return Status::InvalidArgument(
        "NoFDB background output-SST DMA pool is empty");
  }
  if (io_read_window_dma_buffer_size == 0 ||
      io_output_sstable_dma_buffer_size == 0 ||
      io_dma_buffer_alignment == 0) {
    return Status::InvalidArgument(
        "NoFDB background split DMA size is invalid");
  }
  if (io_read_window_dma_buffer_size % io_dma_buffer_alignment != 0 ||
      io_output_sstable_dma_buffer_size % io_dma_buffer_alignment != 0) {
    return Status::InvalidArgument(
        "NoFDB background DMA size must be alignment multiple");
  }
  if (task_pool_capacity == 0 || commit_queue_capacity == 0) {
    return Status::InvalidArgument(
        "NoFDB background task pool and commit inbox must be non-empty");
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
