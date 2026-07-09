#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/nofdb/background/nofdb_background_config.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/index/nofdb_compaction.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/io/nof_client.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/write_batch_internal.h"

#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/transaction_log.h"
#include "rocksdb/write_batch.h"
#include "rocksdb/write_buffer_manager.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool ParseNoFDBEnvBool(const char* name, bool default_value) {
  const char* raw = std::getenv(name);
  if (raw == nullptr || raw[0] == '\0') {
    return default_value;
  }
  std::string value(raw);
  for (char& ch : value) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  return value == "1" || value == "true" || value == "yes" ||
         value == "on";
}

uint64_t ParseNoFDBEnvUint64(const char* name, uint64_t default_value) {
  const char* raw = std::getenv(name);
  if (raw == nullptr || raw[0] == '\0') {
    return default_value;
  }
  return static_cast<uint64_t>(std::strtoull(raw, nullptr, 10));
}

}  // namespace

namespace {

std::string FormatNoFDBBackgroundCoreIds(const std::vector<int>& core_ids) {
  std::ostringstream oss;
  for (size_t i = 0; i < core_ids.size(); ++i) {
    if (i != 0) {
      oss << ",";
    }
    oss << core_ids[i];
  }
  return oss.str();
}

bool NoFDBSkipFinalReapOnExit() {
  const char* value = std::getenv("NOFDB_SKIP_FINAL_REAP_ON_EXIT");
  return value != nullptr &&
         (std::strcmp(value, "1") == 0 || std::strcmp(value, "true") == 0 ||
          std::strcmp(value, "TRUE") == 0 || std::strcmp(value, "yes") == 0 ||
          std::strcmp(value, "YES") == 0);
}

bool NoFDBEval11BackgroundTraceEnabled() {
  const char* value = std::getenv("NOFDB_EVAL11_TRACE_FOREGROUND");
  return value != nullptr &&
         (std::strcmp(value, "1") == 0 || std::strcmp(value, "true") == 0 ||
          std::strcmp(value, "TRUE") == 0 || std::strcmp(value, "yes") == 0 ||
          std::strcmp(value, "YES") == 0);
}

void NoFDBEval11BackgroundTrace(const char* message,
                                const NoFDBImpl* db,
                                const Status& status = Status::OK()) {
  if (!NoFDBEval11BackgroundTraceEnabled()) {
    return;
  }
  std::cerr << "[nofdb-eval11-background] " << message
            << " db=" << static_cast<const void*>(db);
  if (!status.ok()) {
    std::cerr << " status=" << status.ToString();
  }
  std::cerr << '\n';
}

}  // namespace

NoFDBImpl::NoFDBImpl(const DBOptions& options, const std::string& dbname,
                     const bool seq_per_batch, const bool batch_per_txn,
                     bool read_only)
    : options_(options),
      name_(dbname),
      internal_comparator_(BytewiseComparator()),
      env_(options.env),
      nof_initiator_(NoFInitiator::get_instance()),
      whoami_(0),
      whoami_of_current_process_(0),
      ss_manager_(nullptr),
      manifest_(nullptr),
      versions_(nullptr),
      // Thread count (1 HIGH for each flush thread, 1~3 HIGH for each L0 thread
      // and 1~3 LOW for each LN thread)
      low_level_threads_(((1 + NoFDBConfig::compaction_allow_prefetching) *
                          NoFDBConfig::backgroud_thread_num)),
      high_level_threads_(
          NoFDBConfig::lower_concurrency +
          NoFDBConfig::lower_concurrency *
              (1 + NoFDBConfig::compaction_allow_prefetching)),
      // State
      shutdown_(false),
      bg_error_(Status::OK()),
      // diag
      clock_(SystemClock::Default().get()),
      _lock(nullptr),
      _lock_imm_and_version_ref(nullptr)
{
  SetNoFDBLogLevel(NoFDBConfig::default_log_level);
  // Setup background threads (RocksDB env will not let us make threads
  // otherwise)
  NOFDB_LOG_INFO("INFO: NoFDB will use a maximum of %u background threads\n",
                 low_level_threads_ + high_level_threads_);
  env_->SetBackgroundThreads(high_level_threads_ * 2,
                             ROCKSDB_NAMESPACE::Env::Priority::HIGH);
  env_->SetBackgroundThreads(low_level_threads_ * 2,
                             ROCKSDB_NAMESPACE::Env::Priority::LOW);
  _lock = new SpinLock;
  _lock_imm_and_version_ref = new SpinLock;
  _get_and_put_ref = new SpinLock;
}

NoFDBImpl::~NoFDBImpl() 
{
  NOFDB_LOG_INFO("INFO: Shutting down NoFDB\n");
  shutdown_.store(true, std::memory_order_release);
  StopQueuedForegroundWorkers();
  if (NoFDBConfig::wal_buffered_nvmeof_enabled) {
    for (auto& state_holder : owner_runtime_states_) {
      QueuedForegroundWorkerState* state = state_holder.get();
      if (state == nullptr || state->wal_buffer_pool == nullptr) {
        continue;
      }
      if (state->wal_buffer_active != nullptr) {
        Status status =
            SealActiveBufferedWALPage(state, NoFDBWALPageSealReason::kClose);
        if (!status.ok()) {
          state->fatal_status = status;
        }
      }
      while (!state->wal_buffer_sealed.empty() ||
             !state->wal_buffer_submitted.empty()) {
        if (!CompleteQueuedBufferedWALPages(state)) {
          NoFDBForegroundCpuRelax();
        }
        if (!state->fatal_status.ok()) {
          break;
        }
      }
    }
  }
  if (background_service_ != nullptr) {
    background_service_->DrainAndStop();
  }
  {
    mutex_.Lock();
    for (auto& owner : foreground_owners_) {
      if (owner == nullptr || owner->active_wal == nullptr) {
        continue;
      }
      NoFDBWAL* wal = owner->active_wal;
      owner->published_wal.store(nullptr, std::memory_order_release);
      wal->Close(owner->owner_id);
      if (NoFDBConfig::calculate_write_amplification &&
          owner->wal_manager != nullptr) {
        owner->wal_manager->CollectWalBytes(wal);
      }
      wal->Unref();
      if (wal->Getref() <= 1) {
        wal->MarkInactive();
      }
      owner->active_wal = nullptr;
    }
    mutex_.Unlock();
  }
  if (nof_initiator_ != nullptr) {
    NoFClient::CleanupCurrentThreadLocalIO(nof_initiator_);
  }
  if (nof_initiator_ != nullptr) {
    nof_initiator_->shutdown();
  }
  NOFDB_LOG_INFO("INFO: All jobs done - ready to exit\n");
  PrintStats();
  if(NoFDBConfig::calculate_write_amplification){
    uint64_t all_client_write_bytes = 0;
    for (auto* manager : foreground_wal_managers_) {
      if (manager != nullptr) {
        all_client_write_bytes += manager->GetClientWriteBytes();
      }
    }
    std::cerr << "Client Write Bytes: " << all_client_write_bytes << std::endl;
    uint64_t all_wal_write_bytes = 0;
    for (auto* manager : foreground_wal_managers_) {
      if (manager != nullptr) {
        all_wal_write_bytes += manager->GetWalWriteBytes();
      }
    }
    std::cerr << "Wal Write Bytes: " << all_wal_write_bytes << std::endl;
    std::cerr << "Flush Write Bytes: " << this->ss_manager_->GetFlushWriteBytes() << std::endl;
    std::cerr << "Compaction Write Bytes: " << this->ss_manager_->GetCompactionWriteBytes() << std::endl;
    uint64_t all_disk_write_bytes = all_wal_write_bytes + this->ss_manager_->GetFlushWriteBytes() + this->ss_manager_->GetCompactionWriteBytes();
    std::cerr << "All Disk Write Bytes: " << all_disk_write_bytes << std::endl;
    if(all_client_write_bytes != 0){
      std::cerr << "Write Amplification: "
                << static_cast<double>(all_disk_write_bytes) /
                       static_cast<double>(all_client_write_bytes)
                << std::endl;
    }else{
      std::cerr << "Write Amplification: nullptr" << std::endl;
    }
  }

  if (NoFDBSkipFinalReapOnExit()) {
    NOFDB_LOG_INFO(
        "INFO: Skipping final NoFDB ref reaping at process exit\n");
    return;
  }

  // Reaping what we have sown with ref counters
  {
    if (versions_ != nullptr) delete versions_;
    for (auto& owner : foreground_owners_) {
      if (owner == nullptr) {
        continue;
      }
      owner->active.published_epoch.store(nullptr, std::memory_order_release);
      owner->published_wal.store(nullptr, std::memory_order_release);
      if (owner->active.memtable != nullptr) {
        owner->active.memtable->Unref();
        owner->active.memtable = nullptr;
      }
      owner->active.protected_wals.ReleaseAll();
      owner->sealed_epochs.ReleaseAll();
      if (owner->wal_manager != nullptr) {
        owner->wal_manager->Unref();
        owner->wal_manager = nullptr;
      }
    }
    foreground_wal_managers_.clear();
    foreground_owners_.clear();
    if (ss_manager_ != nullptr) ss_manager_->Unref();
    if (manifest_ != nullptr) manifest_->Unref();
    // MODIFIED: deleted
  }
  NOFDB_LOG_INFO("INFO: Exiting\n");
}

NoFDBWriteByteStats NoFDBImpl::GetWriteByteStatsForExport()
{
  NoFDBWriteByteStats stats;
  if (!NoFDBConfig::calculate_write_amplification) {
    return stats;
  }

  for (const auto& owner : foreground_owners_) {
    if (owner == nullptr) {
      continue;
    }
    if (owner->wal_manager != nullptr) {
      stats.client_write_bytes += owner->wal_manager->GetClientWriteBytes();
      stats.wal_write_bytes += owner->wal_manager->GetWalWriteBytes();
    }
    NoFDBWAL* wal = owner->published_wal.load(std::memory_order_acquire);
    if (wal != nullptr) {
      stats.client_write_bytes += wal->GetClientBytes();
      stats.wal_write_bytes += wal->GetWalWriteBytes();
    }
  }

  stats.flush_write_bytes = this->ss_manager_->GetFlushWriteBytes();
  stats.compaction_write_bytes = this->ss_manager_->GetCompactionWriteBytes();
  stats.all_disk_write_bytes = stats.wal_write_bytes +
                               stats.flush_write_bytes +
                               stats.compaction_write_bytes;
  return stats;
}

NoFIOEngineBreakdownStats NoFDBImpl::GetIOEngineBreakdownStatsForExport(
    bool reset)
{
  return reset ? NoFIOEngineSnapshotAndResetStats()
               : NoFIOEngineSnapshotStats();
}

NoFDBRecoveryOpenStats NoFDBImpl::GetRecoveryOpenStats() const {
  NoFDBRecoveryOpenStats stats = recovery_open_stats_;
  stats.runtime_index_rebuild_background_us =
      runtime_index_rebuild_background_us_.load(std::memory_order_acquire);
  stats.runtime_index_rebuild_count =
      runtime_index_rebuild_count_.load(std::memory_order_acquire);
  stats.runtime_index_rebuild_requested =
      stats.runtime_index_rebuild_requested ||
      runtime_index_rebuild_requested_.load(std::memory_order_acquire) ||
      runtime_index_rebuild_running_.load(std::memory_order_acquire) ||
      stats.runtime_index_rebuild_background_us > 0;
  stats.runtime_index_rebuild_done =
      runtime_index_rebuild_done_.load(std::memory_order_acquire);
  return stats;
}

void NoFDBImpl::RequestRuntimeIndexBackgroundRebuild() {
  runtime_index_rebuild_done_.store(false, std::memory_order_release);
  runtime_index_rebuild_count_.store(0, std::memory_order_release);
  runtime_index_rebuild_background_us_.store(0, std::memory_order_release);
  runtime_index_rebuild_requested_.store(true, std::memory_order_release);
  recovery_open_stats_.runtime_index_rebuild_requested = true;
  NoFDBEval11BackgroundTrace("runtime_index_rebuild_requested", this);
}

bool NoFDBImpl::TryAdvanceRuntimeIndexBackgroundRebuild(
    uint32_t worker_id, const std::function<bool()>& should_yield) {
  if (worker_id != 0 || versions_ == nullptr) {
    return false;
  }
  if (!runtime_index_rebuild_requested_.load(std::memory_order_acquire) ||
      runtime_index_rebuild_done_.load(std::memory_order_acquire)) {
    return false;
  }
  bool running = false;
  if (!runtime_index_rebuild_running_.compare_exchange_strong(
          running, true, std::memory_order_acq_rel,
          std::memory_order_acquire)) {
    return false;
  }

  const uint64_t begin_us = clock_->NowMicros();
  NoFClient runtime_index_client(whoami_of_current_process_, true);
  uint64_t rebuilt_count = 0;
  Status status = versions_->RebuildOneRuntimeIndex(
      &runtime_index_client, &rebuilt_count, should_yield);
  const uint64_t elapsed_us = clock_->NowMicros() - begin_us;
  if (elapsed_us > 0) {
    runtime_index_rebuild_background_us_.fetch_add(
        elapsed_us, std::memory_order_acq_rel);
  }
  if (status.ok() && rebuilt_count > 0) {
    runtime_index_rebuild_count_.fetch_add(rebuilt_count,
                                           std::memory_order_acq_rel);
  }
  if (status.ok() && rebuilt_count == 0) {
    runtime_index_rebuild_requested_.store(false, std::memory_order_release);
    runtime_index_rebuild_done_.store(true, std::memory_order_release);
  }
  runtime_index_rebuild_running_.store(false, std::memory_order_release);
  if (status.IsBusy()) {
    return true;
  }
  if (!status.ok()) {
    runtime_index_rebuild_requested_.store(false, std::memory_order_release);
    runtime_index_rebuild_done_.store(false, std::memory_order_release);
    // Runtime-index rebuild is a recovery/open-time read-path warmup. It is
    // not required for foreground writes or for draining sealed MemTables.
    // Treat a failed warmup as best-effort; otherwise a replacement owner can
    // mark the whole background service fatal and stop flush forever.
    NoFDBEval11BackgroundTrace("runtime_index_rebuild_disabled", this,
                               status);
  }
  return true;
}

Status NoFDBImpl::ValidateOptions(const DBOptions& db_options) 
{
  if (db_options.db_paths.size() > 1) {
    return Status::NotSupported("We do not support multiple db paths.");
  }
  // We do not support most other options, but rather we ignore them for now.
  if (!db_options.use_nofdb_impl) {
    return Status::NotSupported("NoFDB function must be enabled to use NoFDB.");
  }
  if (db_options.wal_buffer_size <=
      NoFDBWALSegmentControlCodec::kControlBlockSize) {
    return Status::InvalidArgument(
        "NoFDB WAL buffer size must leave space after segment control block");
  }
  return Status::OK();
}

Status NoFDBImpl::InitNoFInitiator(const std::string dbname)
{
  (void)dbname;
  const int rc = this->nof_initiator_->init(whoami_of_current_process_, true);
  if (rc != 0) {
    return Status::IOError("NoFDB NoF initiator init failed");
  }
  return Status::OK();
}

void NoFDBImpl::SetWhoami(const node_id_t whoami)
{
  this->whoami_ = whoami;
}

void NoFDBImpl::SetWhoamiOfCurrentProcess(
    const node_id_t whoami_of_current_process)
{
  this->whoami_of_current_process_ = whoami_of_current_process;
}

Status NoFDBImpl::InitDB(const DBOptions& options,
                         const size_t memtable_target_size_bytes)
{
  assert(this->nof_initiator_ != nullptr);
  memtable_target_size_bytes_ = memtable_target_size_bytes;
  read_kv_cache_runtime_enabled_.store(
      ParseNoFDBEnvBool("NOFDB_READ_KV_CACHE_ENABLED",
                        NoFDBConfig::enable_read_kv_cache),
      std::memory_order_release);
  const uint64_t read_kv_cache_read_capacity =
      ParseNoFDBEnvUint64(
          "NOFDB_READ_KV_CACHE_READ_ENTRIES",
          NoFDBConfig::read_kv_cache_read_capacity_entries_per_owner);
  const uint64_t read_kv_cache_recent_write_capacity =
      ParseNoFDBEnvUint64(
          "NOFDB_READ_KV_CACHE_RECENT_WRITE_ENTRIES",
          NoFDBConfig::read_kv_cache_recent_write_capacity_entries_per_owner);
  this->_nofdb_thread_num = options.nofdb_thread_num;
  if (this->_nofdb_thread_num == 0 ||
      this->_nofdb_thread_num > NoFDBConfig::nofdb_thread_num) {
    return Status::InvalidArgument("invalid NoFDB thread count");
  }
  if (this->_nofdb_thread_num >
      NoFDBConfig::foreground_owner_layout_capacity) {
    return Status::InvalidArgument(
        "NoFDB thread count exceeds foreground owner layout capacity");
  }
  foreground_read_threads_.resize(this->_nofdb_thread_num);
  queued_foreground_workers_.resize(this->_nofdb_thread_num);
  owner_runtime_states_.resize(this->_nofdb_thread_num);
  foreground_owner_count_ = static_cast<uint32_t>(this->_nofdb_thread_num);
  foreground_owners_.clear();
  foreground_owners_.reserve(foreground_owner_count_);
  foreground_wal_managers_.clear();
  foreground_wal_managers_.reserve(foreground_owner_count_);
  const node_id_t local_io_node =
      options.is_degraded_service
          ? static_cast<node_id_t>(options.whoami_of_current_process)
          : whoami_;
  const node_id_t logical_io_node = whoami_;
  for (uint64_t i = 0; i < this->_nofdb_thread_num; ++i) {
    foreground_read_threads_[i].reset(
        new ForegroundReadThreadState(local_io_node));
    queued_foreground_workers_[i].reset(new QueuedForegroundWorkerState(i));
    owner_runtime_states_[i].reset(new QueuedForegroundWorkerState(i));
    owner_runtime_states_[i]->outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
    owner_runtime_states_[i]->pending_write.tickets.reserve(
        NoFDBConfig::foreground_queue_batch_max_records);
    owner_runtime_states_[i]->pending_write.records.reserve(
        NoFDBConfig::foreground_queue_batch_max_records);
    owner_runtime_states_[i]->read_outstanding.reserve(
        NoFDBConfig::foreground_queue_max_outstanding_batches);
  }

  // Setup info string
  std::ostringstream info_str;

  // Get device info
  NOF_LOG_NAMESPACE::DeviceInfo device_info;
  device_info.lba_cap = this->nof_initiator_->get_block_num();
  device_info.max_lba = this->nof_initiator_->get_block_num();
  device_info.min_lba = 0;
  device_info.lba_size = this->nof_initiator_->get_block_size();
  device_info.max_size_for_single_append = this->nof_initiator_->max_xfer_size();
  NOFDB_LOG_INFO("\nInitDB---------------------------------------------------------------------------------------------\n"
                 "device_info.lba_cap: %lu\ndevice_info.max_lba: %lu\ndevice_info.min_lba: %lu\ndevice_info.lba_size: %lu\ndevice_info.max_size_for_single_append: %lu\n"
                 "InitDB---------------------------------------------------------------------------------------------\n",
                 device_info.lba_cap, device_info.max_lba, device_info.min_lba, device_info.lba_size, device_info.max_size_for_single_append);
  uint64_t block_start = whoami_ * NoFDBConfig::lba_capacity;
  uint64_t block_step = 0;

  // Init metadata store
  {
    block_step = NoFDBConfig::metadata_reserved_blocks;
    NoFClient* nof_client = new NoFClient(logical_io_node);
    manifest_ = new NoFDBManifest(device_info, block_start, block_start + block_step, nof_client);
    manifest_->Ref();
    NOFDB_LOG_INFO("INFO: NoFDB metadata store initialised, block_start: %lu, block_end: %lu\n", block_start, block_start + block_step);
    block_start += block_step;
  }

  // Init WALs
  {
    uint64_t blocks_step = NoFDBConfig::wal_count * NoFDBConfig::blocks_foreach_wal;
    for (uint32_t i = 0; i < foreground_owner_count_; i++) {
      NoFClient *nof_client = new NoFClient(logical_io_node);
      uint64_t before = clock_->NowMicros();
      NoFDBDefaultWALManager* manager =
          new NoFDBWALManager<NoFDBConfig::wal_count>(
              device_info, block_start, block_start + blocks_step, nof_client,
              this->_nofdb_thread_num, whoami_, 0, options.wal_buffer_size,
              options.is_degraded_service, options.whoami_of_current_process);
      const uint64_t wal_buffer_init_us = clock_->NowMicros() - before;
      recovery_open_stats_.wal_buffer_init_us += wal_buffer_init_us;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      if(NoFDBConfig::print_breakdown_recover_time){
        std::cerr << "wal_buffer recover_time(us): " << wal_buffer_init_us << std::endl;
      }
#endif
      manager->Ref();
      foreground_wal_managers_.push_back(manager);
      NOFDB_LOG_INFO("INFO: WAL manager %lu initialised, block_start: %lu, block_end: %lu\n", i, block_start, block_start + blocks_step);
      block_start += blocks_step;
    }
  }

  // Init SSTable manager
  {
    // TRACE: Init Manager
    ss_manager_ = NoFDBSSTableManager::NewNoFDBSSTableManager(whoami_, device_info).value_or(nullptr);
    if (ss_manager_ == nullptr) {
      NOFDB_LOG_ERROR("ERROR: Could not initialise SSTable manager\n");
      return Status::Corruption();
    }
    ss_manager_->Ref();
    // Add init sstable manager, and manager initializes sstable allocator
    // TRACE: Init Manager
    ss_manager_->InitManager();
    // info_str << ss_manager_->LayoutDivisionString();
  }

  // Init Memtables, table ache and version structure
  {
    for (uint32_t i = 0; i < foreground_owner_count_; i++) {
      std::unique_ptr<NoFDBForegroundOwnerState> owner(
          new NoFDBForegroundOwnerState(i));
      owner->storage_stripe =
          NoFDBConfig::lower_concurrency == 0
              ? 0
              : static_cast<uint8_t>(i % NoFDBConfig::lower_concurrency);
      owner->wal_manager = foreground_wal_managers_[i];
      owner->active.owner_id = i;
      owner->active.storage_stripe = owner->storage_stripe;
      owner->active.mem_epoch_id = 1;
      owner->active.wal_epoch_count = 1;
      owner->active.memtable = new NoFDBMemtable(
          options, internal_comparator_, memtable_target_size_bytes_);
      owner->active.memtable->Ref();
      owner->active.epoch_owner.reset(
          new NoFDBForegroundEpoch(owner->active.memtable,
                                   owner->active.mem_epoch_id));
      owner->active.published_epoch.store(owner->active.epoch_owner.get(),
                                          std::memory_order_release);
      if (NoFDBConfig::enable_read_kv_cache &&
          read_kv_cache_read_capacity + read_kv_cache_recent_write_capacity >
              0) {
        owner->read_kv_cache.reset(new ReadKVCache(
            read_kv_cache_read_capacity,
            read_kv_cache_recent_write_capacity));
      }
      foreground_owners_.push_back(std::move(owner));
    }

    versions_ = new NoFDBVersionSet(internal_comparator_, ss_manager_,
                                    manifest_, device_info.lba_size);
  }

  NoFDBBackgroundConfig background_config;
  Status background_status =
      NoFDBBackgroundConfig::FromNoFDBConfig(&background_config);
  if (!background_status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Invalid NoFDB background service config: %s\n",
                    background_status.ToString().c_str());
    return background_status;
  }
  // Degraded service keeps the logical metadata/WAL namespace of the failed
  // owner, but background local I/O must run from the physical replacement
  // node. Otherwise flush/compaction can target the failed node's local path.
  background_service_.reset(
      new NoFDBBackgroundService(background_config, local_io_node));
  background_service_->AttachDB(this);
  background_status = background_service_->Start();
  if (!background_status.ok()) {
    NOFDB_LOG_ERROR("ERROR: NoFDB background service start failed: %s\n",
                    background_status.ToString().c_str());
    return background_status;
  }
  const NoFDBBackgroundStartupStats background_stats =
      background_service_->SnapshotStartupStats();
  const std::string background_core_ids =
      FormatNoFDBBackgroundCoreIds(background_stats.worker_core_ids);
  NOFDB_LOG_INFO(
      "INFO: NoFDB background polling service started, workers: %u, "
      "started: %u, cores: %s, affinity_success: %s, logical_io_node: %u, "
      "local_io_node: %u, degraded: %s\n",
      background_stats.worker_count, background_stats.started_workers,
      background_core_ids.c_str(),
      background_stats.affinity_success ? "true" : "false",
      static_cast<unsigned int>(logical_io_node),
      static_cast<unsigned int>(local_io_node),
      options.is_degraded_service ? "true" : "false");
  if (NoFDBEval11BackgroundTraceEnabled()) {
    std::cerr << "[nofdb-eval11-background] started workers="
              << background_stats.worker_count
              << " started=" << background_stats.started_workers
              << " cores=" << background_core_ids
              << " affinity_success="
              << (background_stats.affinity_success ? "true" : "false")
              << " logical_io_node="
              << static_cast<unsigned int>(logical_io_node)
              << " local_io_node=" << static_cast<unsigned int>(local_io_node)
              << " degraded="
              << (options.is_degraded_service ? "true" : "false") << '\n';
  }

  return Status::OK();
}

void NoFDBImpl::SetReadKVCacheRuntimeEnabled(bool enabled) {
  read_kv_cache_runtime_enabled_.store(enabled, std::memory_order_release);
}

void NoFDBImpl::ClearReadKVCacheForOwner(uint64_t owner_id,
                                         bool reset_stats) {
  if (owner_id >= foreground_owners_.size()) {
    return;
  }
  NoFDBForegroundOwnerState* owner = foreground_owners_[owner_id].get();
  if (owner == nullptr || owner->read_kv_cache == nullptr) {
    return;
  }
  if (reset_stats) {
    owner->read_kv_cache->ClearAndResetStats();
  } else {
    owner->read_kv_cache->Clear();
  }
}

ReadKVCacheStats NoFDBImpl::GetReadKVCacheStatsForOwner(
    uint64_t owner_id) const {
  ReadKVCacheStats stats;
  if (owner_id >= foreground_owners_.size()) {
    return stats;
  }
  const NoFDBForegroundOwnerState* owner = foreground_owners_[owner_id].get();
  if (owner == nullptr || owner->read_kv_cache == nullptr) {
    return stats;
  }
  return owner->read_kv_cache->SnapshotStats();
}

NoFDBWALBufferStats NoFDBImpl::GetWALBufferStatsForOwner(
    uint64_t owner_id) const {
  NoFDBWALBufferStats stats;
  stats.enabled = NoFDBConfig::wal_buffered_nvmeof_enabled;
  if (owner_id >= owner_runtime_states_.size()) {
    return stats;
  }
  const QueuedForegroundWorkerState* state =
      owner_runtime_states_[owner_id].get();
  if (state == nullptr) {
    return stats;
  }
  stats.records_buffered =
      state->wal_buffer_records_buffered.load(std::memory_order_relaxed);
  stats.client_payload_bytes =
      state->wal_buffer_client_payload_bytes.load(std::memory_order_relaxed);
  stats.pages_sealed =
      state->wal_buffer_pages_sealed.load(std::memory_order_relaxed);
  stats.pages_submitted =
      state->wal_buffer_pages_submitted.load(std::memory_order_relaxed);
  stats.pages_completed =
      state->wal_buffer_pages_completed.load(std::memory_order_relaxed);
  stats.pages_failed =
      state->wal_buffer_pages_failed.load(std::memory_order_relaxed);
  return stats;
}

void NoFDBImpl::RecoverBackgroundFlow() 
{
  const uint64_t begin_us = clock_->NowMicros();
  NOFDB_LOG_INFO("INFO: RecoverBackgroundFlow begin\n");
  // Make WALs lively again
  for (auto& owner : foreground_owners_) {
    if (owner == nullptr || owner->wal_manager == nullptr) {
      continue;
    }
    const uint64_t active_generation =
        owner->next_wal_epoch_id == 0 ? 0 : owner->next_wal_epoch_id - 1;
    owner->active_wal = owner->wal_manager->GetCurrentWAL(active_generation);
    if (owner->active_wal == nullptr) {
      bg_error_ = Status::IOError("NoFDB recover foreground WAL publish failed");
      return;
    }
    PublishOwnerForegroundWAL(owner.get(), owner->active_wal);
  }
  // The background polling service discovers sealed MemTable epochs directly
  // from each owner ring. No Env flush or LN compaction job is scheduled here.
  NOFDB_LOG_INFO("INFO: RecoverBackgroundFlow success\n");
  recovery_open_stats_.background_flow_us += clock_->NowMicros() - begin_us;
}

Status NoFDBImpl::Recover() 
{
  NOFDB_LOG_INFO("INFO: recovering NoFDB\n");
  recovery_open_stats_.force_fresh = options_.nofdb_force_fresh;
  const uint64_t recover_begin_us = clock_->NowMicros();
  Status status;

  if (options_.nofdb_force_fresh) {
    const uint64_t fresh_begin_us = clock_->NowMicros();
    NOFDB_LOG_INFO("INFO: force fresh NoFDB raw-device metadata\n");
    status = manifest_->Reset();
    if (!status.ok()) {
      NOFDB_LOG_ERROR("manifest fresh reset fail\n");
      return status;
    }

    for (auto* manager : foreground_wal_managers_) {
      if (manager == nullptr) {
        continue;
      }
      status = manager->ResetAllForFreshOpenDestructive();
      if (!status.ok()) {
        NOFDB_LOG_ERROR("wal fresh reset fail\n");
        return status;
      }
    }

    NoFDBWALRecoveredState owner_wal_state;
    status = BuildOwnerWALStateSnapshot(&owner_wal_state);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("fresh owner WAL state init fail\n");
      return status;
    }
    status = versions_->InitializeFreshMetadata(&owner_wal_state);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("fresh version init fail\n");
      return status;
    }
    versions_->SetLastSequence(0);
    recovery_open_stats_.fresh_reset_us += clock_->NowMicros() - fresh_begin_us;
    RecoverBackgroundFlow();
    recovery_open_stats_.recover_total_us += clock_->NowMicros() - recover_begin_us;
    return Status::OK();
  }

  uint64_t before = clock_->NowMicros();
  NOFDB_LOG_INFO("INFO: recover version begin\n");
  // Recover index structure
  status = versions_->Recover();
  if (!status.ok()) {
    NOFDB_LOG_ERROR("version recover fail\n");
    return status;
  }
  NOFDB_LOG_INFO("INFO: recover version end\n");
  const uint64_t manifest_recover_us = clock_->NowMicros() - before;
  recovery_open_stats_.manifest_recover_us += manifest_recover_us;
  recovery_open_stats_.version_manifest_recover_us += manifest_recover_us;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  if(NoFDBConfig::print_breakdown_recover_time){
    std::cerr << "version and manifest recover_time(us): " << recovery_open_stats_.version_manifest_recover_us << std::endl;
  }
#endif

  // S16-D01: normal recovery never auto-fresh/resets; error_if_exists reports
  // an already-published metadata chain as an existing DB.
  if (options_.error_if_exists) {
    return Status::InvalidArgument("DB already exists");
  }

  // Recover WAL and MVCC
  {
    before = clock_->NowMicros();
    NOFDB_LOG_INFO("INFO: recover wal begin\n");
    SequenceNumber max_seq = 0;
    const NoFDBWALRecoveredState& wal_state =
        versions_->recovered_wal_state();
    if (wal_state.owners.empty()) {
      return Status::Corruption("NoFDB metadata owner WAL state missing");
    }
    for (auto& owner : foreground_owners_) {
      if (owner == nullptr || owner->wal_manager == nullptr ||
          owner->active.memtable == nullptr) {
        continue;
      }
      const NoFDBOwnerWALStateEntry* owner_wal_state = nullptr;
      for (const NoFDBOwnerWALStateEntry& candidate : wal_state.owners) {
        if (candidate.owner_id == owner->owner_id) {
          owner_wal_state = &candidate;
          break;
        }
      }
      if (owner_wal_state == nullptr) {
        return Status::Corruption("NoFDB metadata owner WAL state incomplete");
      }
      SequenceNumber owner_seq = 0;
      status = owner->wal_manager->RecoverFromMetadataState(
          *owner_wal_state, owner->active.memtable, &owner_seq);
      if (!status.ok()) {
        break;
      }
      owner->next_wal_epoch_id = owner_wal_state->active_generation + 1;
      owner->active.wal_epoch_count =
          owner_wal_state->active_generation >=
                  owner_wal_state->replay_start_generation
              ? owner_wal_state->active_generation -
                    owner_wal_state->replay_start_generation + 1
              : 1;
      owner->applied_sequence.store(owner_seq, std::memory_order_release);
      max_seq = std::max(max_seq, owner_seq);
    }
    if (!status.ok()) {
      NOFDB_LOG_INFO("INFO: recover wal fail\n");
      return status;
    }
    versions_->SetLastSequence(max_seq);
    NOFDB_LOG_INFO("INFO: recover wal end\n");
    recovery_open_stats_.wal_replay_us += clock_->NowMicros() - before;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    if(NoFDBConfig::print_breakdown_recover_time){
      std::cerr << "wal recover_time(us): " << recovery_open_stats_.wal_replay_us << std::endl;
    }
#endif
  }

  // Recover flow
  RecoverBackgroundFlow();
  before = clock_->NowMicros();
  RequestRuntimeIndexBackgroundRebuild();
  recovery_open_stats_.runtime_index_rebuild_submit_us +=
      clock_->NowMicros() - before;
  recovery_open_stats_.recover_total_us += clock_->NowMicros() - recover_begin_us;
  return status;
}

Status NoFDBImpl::Open(
    const DBOptions& db_options, const std::string& name,
    const std::vector<ColumnFamilyDescriptor>& column_families,
    std::vector<ColumnFamilyHandle*>* handles, DB** dbptr,
    const bool seq_per_batch, const bool batch_per_txn) 
{
  Status status;
  const uint64_t open_begin_us = SystemClock::Default()->NowMicros();
  // check options
  status = ValidateOptions(db_options);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Invalid options for NoFDB\n");
    return status;
  }
  // Do not support column families, just clear them
  handles->clear();

  // NoFDB treats RocksDB's public write_buffer_size option as a MemTable
  // target-size override. Keep NoFDB internals named by the actual object.
  size_t memtable_target_size_bytes =
      NoFDBConfig::memtable_target_size_bytes;
  for (auto cf : column_families) {
    memtable_target_size_bytes =
        std::max(memtable_target_size_bytes, cf.options.write_buffer_size);
  }

  NoFDBImpl* impl = new NoFDBImpl(db_options, name);
  impl->recovery_open_stats_.Reset();
  impl->recovery_open_stats_.force_fresh = db_options.nofdb_force_fresh;

  const node_id_t logical_whoami = static_cast<node_id_t>(db_options.whoami);
  const node_id_t current_process_whoami =
      db_options.is_degraded_service
          ? static_cast<node_id_t>(db_options.whoami_of_current_process)
          : logical_whoami;
  impl->SetWhoami(logical_whoami);
  impl->SetWhoamiOfCurrentProcess(current_process_whoami);
  // initiated nof connection
  std::cerr << "NoFDBImpl::Open InitNoFInitiator begin: whoami="
            << static_cast<unsigned int>(logical_whoami)
            << " current_process_whoami="
            << static_cast<unsigned int>(current_process_whoami)
            << " degraded=" << db_options.is_degraded_service << std::endl;
  uint64_t phase_begin_us = impl->clock_->NowMicros();
  status = impl->InitNoFInitiator("NoFDB");
  impl->recovery_open_stats_.init_nof_us =
      impl->clock_->NowMicros() - phase_begin_us;
  if (!status.ok()) {
    std::cerr << "NoFDBImpl::Open InitNoFInitiator failed: "
              << status.ToString() << std::endl;
    delete impl;
    return status;
  }
  std::cerr << "NoFDBImpl::Open InitNoFInitiator done" << std::endl;

  // Divide device and recover/create components
  std::cerr << "NoFDBImpl::Open InitDB begin" << std::endl;
  phase_begin_us = impl->clock_->NowMicros();
  status = impl->InitDB(db_options, memtable_target_size_bytes);
  impl->recovery_open_stats_.init_db_us =
      impl->clock_->NowMicros() - phase_begin_us;
  if (!status.ok()) {
    std::cerr << "NoFDBImpl::Open InitDB failed: " << status.ToString()
              << std::endl;
    delete impl;
    return status;
  }
  std::cerr << "NoFDBImpl::Open InitDB done" << std::endl;

  // Lock to ensure we are master of NoFDB, not bg threads
  std::cerr << "NoFDBImpl::Open Recover begin" << std::endl;
  impl->mutex_.Lock();
  status = impl->Recover();
  impl->mutex_.Unlock();
  impl->recovery_open_stats_.open_total_us =
      SystemClock::Default()->NowMicros() - open_begin_us;
  std::cerr << "NoFDBImpl::Open Recover done: " << status.ToString()
            << std::endl;

  // Return DB or null based on state
  if (status.ok()) {
    *dbptr = reinterpret_cast<DB*>(impl);
  } else {
    delete impl;
  }
  return status;
}

Status NoFDBImpl::Close() {
  NOFDB_LOG_INFO("INFO: Closing: waiting for background jobs to finish\n");
  shutdown_.store(true, std::memory_order_release);
  StopQueuedForegroundWorkers();
  if (background_service_ != nullptr) {
    background_service_->DrainAndStop();
  }
  NOFDB_LOG_ERROR("ERROR: Closing: Not implemented\n");
  return Status::OK();
}

Status NoFDBImpl::DestroyDB(const std::string& dbname,
                              const Options& options) 
{
  Options reset_options(options);
  reset_options.nofdb_force_fresh = true;
  NoFDBImpl* impl = new NoFDBImpl(reset_options, dbname);
  NOFDB_LOG_INFO("INFO: Attempting explicit destructive NoFDB reset...\n");
  Status status = impl->Recover();
  impl->shutdown_.store(true, std::memory_order_release);
  impl->StopQueuedForegroundWorkers();
  if (impl->background_service_ != nullptr) {
    impl->background_service_->DrainAndStop();
  }
  impl->nof_initiator_->shutdown();
  if (status.ok()) {
    NOFDB_LOG_INFO("INFO: NoFDB destructive reset completed\n");
  } else {
    NOFDB_LOG_ERROR("ERROR: NoFDB destructive reset failed\n");
  }
  delete impl;
  return status;
}

int NoFDBImpl::NumberLevels(ColumnFamilyHandle* column_family) {
  return NoFDBConfig::level_count;
}

const std::string& NoFDBImpl::GetName() const { return name_; }

Env* NoFDBImpl::GetEnv() const { return env_; }

Options NoFDBImpl::GetOptions(ColumnFamilyHandle* column_family) const {
  Options options(options_, ColumnFamilyOptions());
  return options;
}

DBOptions NoFDBImpl::GetDBOptions() const { return options_; };

SequenceNumber NoFDBImpl::GetLatestSequenceNumber() const {
  return versions_->LastSequence();
}

}  // namespace ROCKSDB_NAMESPACE
