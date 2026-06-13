#include "db/nofdb/nofdb_impl.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <set>
#include <string>
#include <vector>

#include "db/column_family.h"
#include "db/memtable.h"
#include "db/nofdb/index/nofdb_compaction.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/index/nofdb_version_set.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/table/nofdb_table_cache.h"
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

NoFDBImpl::NoFDBImpl(const DBOptions& options, const std::string& dbname,
                     const bool seq_per_batch, const bool batch_per_txn,
                     bool read_only)
    : options_(options),
      name_(dbname),
      internal_comparator_(BytewiseComparator()),
      env_(options.env),
      nof_initiator_(NoFInitiator::get_instance()),
      ss_manager_(nullptr),
      manifest_(nullptr),
      table_cache_(nullptr),
      versions_(nullptr),
      // Thread count (1 HIGH for each flush thread, 1~3 HIGH for each L0 thread
      // and 1~3 LOW for each LN thread)
      low_level_threads_(((1 + NoFDBConfig::compaction_allow_prefetching +
                          NoFDBConfig::compaction_allow_deferring_writes) * NoFDBConfig::backgroud_thread_num)),
      high_level_threads_(
          NoFDBConfig::lower_concurrency +
          NoFDBConfig::lower_concurrency *
              (1 + NoFDBConfig::compaction_allow_prefetching +
               NoFDBConfig::compaction_allow_deferring_writes +
               NoFDBConfig::flushes_allow_deferring_writes)),
      // State
      bg_work_l0_finished_signal_(&mutex_),
      bg_work_finished_signal_(&mutex_),
      bg_flush_work_finished_signal_(&mutex_),
      bg_compaction_signal_(&mutex_),
      bg_compaction_l0_scheduled_(false),
      //bg_compaction_scheduled_(false),
      shutdown_(false),
      bg_error_(Status::OK()),
      forced_schedule_(false),
      // diag
      clock_(SystemClock::Default().get()),
      _lock(nullptr),
      _lock_imm_and_version_ref(nullptr)
{
  SetNoFDBLogLevel(NoFDBConfig::default_log_level);
  // The following variables are set to safeguards
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    wal_man_[i] = nullptr;
    mem_[i] = nullptr;
    imm_[i] = nullptr;
    active_mem_epoch_id_[i] = 1;
    next_mem_epoch_id_[i] = 2;
    active_mem_wal_epoch_count_[i] = 1;
    next_wal_epoch_id_[i] = 2;
    active_foreground_epoch_[i].store(nullptr, std::memory_order_relaxed);
    for (uint64_t j = 0; j < NoFDBConfig::nofdb_thread_num; ++j) {
      foreground_wal_[i][j].store(nullptr, std::memory_order_relaxed);
    }
    bg_flush_scheduled_[i] = false;
  }
  for(uint64_t i = 0; i < NoFDBConfig::backgroud_thread_num; i++){
    this->bg_compaction_scheduled_[i] = false;
  }
  std::fill(compactions_.begin(), compactions_.end(), 0);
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
  StopQueuedForegroundWorkers();
  {
    mutex_.Lock();
    if (NoFDBConfig::use_hotpoint_cache && this->_hotpoint_cache != nullptr) {
      while(true){
        std::pair<std::string, std::string> item = this->_hotpoint_cache->GetNextHotspotItem();
        if(item.first == ""){
          break;
        }
        std::string key = item.first;
        std::string value = item.second;
        WriteBatch batch;
        if(value == ""){
          batch.Delete(key);
        }else{
          batch.Put(key, value);
        }
        WriteOptions options = rocksdb::WriteOptions();
        Write(options, &batch);
      }
    }

    while (bg_compaction_l0_scheduled_ || AnyLNCompactionScheduled() ||
           AnyFlushScheduled()) {
      shutdown_ = true;
      printf("busy, wait before closing\n");
      if (bg_compaction_l0_scheduled_) {
        bg_work_l0_finished_signal_.Wait();
      }
      if (AnyLNCompactionScheduled()) {
        bg_work_finished_signal_.Wait();
      }
      if (AnyFlushScheduled()) {
        bg_flush_work_finished_signal_.Wait();
      }
    }
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      for(uint64_t j = 0; j < this->_nofdb_thread_num; j++){
        if (wal_[i][j] != nullptr) {
          wal_[i][j]->Close(j);
          if (NoFDBConfig::calculate_write_amplification) {
            wal_man_[i]->CollectWalBytes(wal_[i][j]);
          }
          wal_[i][j]->Unref();
          if(wal_[i][j]->Getref() <= 1){
            wal_[i][j]->MarkInactive();
          }
        }
      }
    }
    mutex_.Unlock();
  }
  NOFDB_LOG_INFO("INFO: All jobs done - ready to exit\n");
  PrintStats();
  if(NoFDBConfig::calculate_write_amplification){
    uint64_t all_client_write_bytes = 0;
    for(uint64_t i = 0; i < NoFDBConfig::lower_concurrency; i++){
      all_client_write_bytes = all_client_write_bytes + this->wal_man_[i]->GetClientWriteBytes();
    }
    std::cerr << "Client Write Bytes: " << all_client_write_bytes << std::endl;
    uint64_t all_wal_write_bytes = 0;
    for(uint64_t i = 0; i < NoFDBConfig::lower_concurrency; i++){
      all_wal_write_bytes = all_wal_write_bytes + this->wal_man_[i]->GetWalWriteBytes();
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

  // Reaping what we have sown with ref counters
  {
    if (versions_ != nullptr) delete versions_;
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      if (sealed_mem_epochs_[i].empty() && imm_[i] != nullptr) {
        imm_[i]->Unref();
      }
      for (auto& epoch : sealed_mem_epochs_[i]) {
        if (epoch.memtable != nullptr) {
          epoch.memtable->Unref();
        }
        ReleaseWALRefs(&epoch.protected_wals);
      }
      sealed_mem_epochs_[i].clear();
      imm_[i] = nullptr;
      ReleaseWALRefs(&active_mem_wal_refs_[i]);
      if (wal_man_[i] != nullptr) wal_man_[i]->Unref();
    }
    if (ss_manager_ != nullptr) ss_manager_->Unref();
    if (manifest_ != nullptr) manifest_->Unref();
    if (table_cache_ != nullptr) delete table_cache_;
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

  for (uint64_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    stats.client_write_bytes += this->wal_man_[i]->GetClientWriteBytes();
    stats.wal_write_bytes += this->wal_man_[i]->GetWalWriteBytes();
    for (uint64_t j = 0; j < this->_nofdb_thread_num; j++) {
      NoFDBWAL* wal = this->wal_[i][j];
      if (wal == nullptr) {
        continue;
      }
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

Status NoFDBImpl::ValidateOptions(const DBOptions& db_options) 
{
  if (db_options.db_paths.size() > 1) {
    return Status::NotSupported("We do not support multiple db paths.");
  }
  // We do not support most other options, but rather we ignore them for now.
  // FIXME: where is use_nofdb_impl?
  if (!db_options.use_nofdb_impl) {
    return Status::NotSupported("NoFDB function must be enabled to use NoFDB.");
  }
  return Status::OK();
}

Status NoFDBImpl::InitNoFInitiator(const std::string dbname)
{
  this->nof_initiator_->init(whoami_, true);
  return Status::OK();
}

void NoFDBImpl::SetWhoami(const node_id_t whoami)
{
  this->whoami_ = whoami;
}

Status NoFDBImpl::InitDB(const DBOptions& options,
                         const size_t max_write_buffer_size) 
{
  assert(this->nof_initiator_ != nullptr);
  max_write_buffer_size_ = max_write_buffer_size;
  this->_nofdb_thread_num = options.nofdb_thread_num;
  if (this->_nofdb_thread_num == 0 ||
      this->_nofdb_thread_num > NoFDBConfig::nofdb_thread_num) {
    return Status::InvalidArgument("invalid NoFDB thread count");
  }
  async_write_threads_.resize(this->_nofdb_thread_num);
  async_read_threads_.resize(this->_nofdb_thread_num);
  queued_write_workers_.resize(this->_nofdb_thread_num);
  for (uint64_t i = 0; i < this->_nofdb_thread_num; ++i) {
    async_write_threads_[i].reset(new AsyncWriteThreadState());
    async_read_threads_[i].reset(new AsyncReadThreadState(whoami_));
    queued_write_workers_[i].reset(new QueuedForegroundWorkerState(i));
  }

  // Setup info string
  std::ostringstream info_str;
  // TODO: add LBA info

  // Get device info
  NOF_LOG_NAMESPACE::DeviceInfo device_info;
  // TODO: generate device_info from initiator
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

  // Init manifest
  {
    block_step = NoFDBConfig::manifest_blocks;
    NoFClient* nof_client = new NoFClient(whoami_);
    manifest_ = new NoFDBManifest(device_info, block_start, block_start + block_step, nof_client);
    manifest_->Ref();
    NOFDB_LOG_INFO("INFO: Manifest initialised, block_start: %lu, block_end: %lu\n", block_start, block_start + block_step);
    block_start += block_step;
  }

  // Init WALs
  {
    uint64_t blocks_step = NoFDBConfig::wal_count * NoFDBConfig::blocks_foreach_wal;
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      NoFClient *nof_client = new NoFClient(whoami_);
      uint64_t before = NOFDB_DIAG_TIME_START(clock_);
      wal_man_[i] = new NoFDBWALManager<NoFDBConfig::wal_count>(device_info, block_start, block_start + blocks_step, nof_client, this->_nofdb_thread_num, whoami_, 0, options.wal_buffer_size, options.is_degraded_service, options.whoami_of_current_process);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
      if(NoFDBConfig::print_breakdown_recover_time){
        std::cerr << "wal_buffer recover_time(us): " << clock_->NowMicros() - before << std::endl;
      }
#endif
      wal_man_[i]->Ref();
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
    // TODO: info of sstable manager
    // info_str << ss_manager_->LayoutDivisionString();
  }

  // Init Memtables, table ache and version structure
  {
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      mem_[i] = new NoFDBMemtable(options, internal_comparator_, max_write_buffer_size_);
      mem_[i]->Ref();
      active_foreground_epoch_owner_[i].reset(
          new NoFDBForegroundEpoch(mem_[i], active_mem_epoch_id_[i]));
      active_foreground_epoch_[i].store(
          active_foreground_epoch_owner_[i].get(),
          std::memory_order_release);
    }

    Options opts(options, ColumnFamilyOptions());
    table_cache_ = new NoFDBTableCache(opts, internal_comparator_, 4 * 1024 * 1024, ss_manager_);
    if(NoFDBConfig::use_index_cache){
      this->_index_cache = new NoFDBIndexCache(opts, internal_comparator_, 4 * 1024 * 1024, ss_manager_, this->_nofdb_thread_num, whoami_);
      if (_index_cache == nullptr) {
        NOFDB_LOG_ERROR("ERROR: Could not initialise index cache\n");
        return Status::Corruption();
      }
    }else{
      this->_index_cache = nullptr;
    }
    if(NoFDBConfig::use_global_index_cache){
      this->_global_index_cache = new NoFDBGlobalIndexCache(whoami_, device_info.lba_size, &internal_comparator_);
      if(this->_global_index_cache == nullptr){
        NOFDB_LOG_ERROR("ERROR: Create Global index cache fail\n");
        return Status::Corruption();
      }
    }else if(NoFDBConfig::use_flatmap_cache){
      this->_flatmap_cache = new NoFDBFlatMapCache(whoami_, device_info.lba_size, &internal_comparator_, NoFDBConfig::flatmap_num, NoFDBConfig::init_flatmap_l1_cache_size, NoFDBConfig::init_flatmap_l2_cache_size);
      if(this->_flatmap_cache == nullptr){
        NOFDB_LOG_ERROR("ERROR: Create FlatMap Cache fail\n");
        return Status::Corruption();
      }
    }else{
      this->_global_index_cache = nullptr;
      this->_flatmap_cache = nullptr;
    }

    versions_ = new NoFDBVersionSet(internal_comparator_, ss_manager_, manifest_, device_info.lba_size,
            table_cache_, this->env_, this->_index_cache, this->_global_index_cache, this->_flatmap_cache);
  }

  if(NoFDBConfig::use_hotpoint_cache){
    this->_hotpoint_cache = new NoFDBHotPointCache(this->_nofdb_thread_num, NoFDBConfig::hotpoint_cache_l1_size, NoFDBConfig::hotpoint_cache_l2_size, wal_man_[0]->GetBuffers(), wal_man_[0]->GetRdmaBlock(), options.is_degraded_service);
    if(this->_hotpoint_cache == nullptr){
      NOFDB_LOG_ERROR("ERROR: Create HotPoint Cache fail\n");
      return Status::Corruption();
    }
  }else{
    this->_hotpoint_cache = nullptr;
  }

  return Status::OK();
}

void NoFDBImpl::RecoverBackgroundFlow() 
{
  NOFDB_LOG_INFO("INFO: RecoverBackgroundFlow begin\n");
  // Make WALs lively again
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    for(uint64_t j = 0; j < this->_nofdb_thread_num; j++){
      wal_[i][j] = wal_man_[i]->GetCurrentWAL(versions_->LastSequence());
      PublishForegroundWAL(static_cast<uint8_t>(i), j, wal_[i][j]);
    }
    // We must force flush all WALs if there is not enough space.
    // if (!wal_man_[i]->WALAvailable()) {
    //   NOFDB_LOG_INFO("INFO: RecoverBackgroundFlow wal space not enough\n");
    //   if (mem_[i]->GetInternalSize() > 0) {
    //     imm_[i] = mem_[i];
    //     mem_[i] = new NoFDBMemtable(options_, internal_comparator_, max_write_buffer_size_);
    //     mem_[i]->Ref();
    //     for(uint64_t j = 0; j < NoFDBConfig::nofdb_thread_num; j++){
    //       mem_for_thread_[i][j] = mem_[i];
    //       mem_for_thread_[i][j]->Ref();
    //     }
    //   }
    //   MaybeScheduleFlush(i);
    //   while (!wal_man_[i]->WALAvailable()) {
    //     bg_flush_work_finished_signal_.Wait();
    //   }
    // }
  }
  // Reinstigate background jobs
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    MaybeScheduleFlush(i);
  }
  // MaybeScheduleCompactionL0();
  // MaybeScheduleCompaction(false);
  NOFDB_LOG_INFO("INFO: RecoverBackgroundFlow success\n");
}

Status NoFDBImpl::Recover() 
{
  NOFDB_LOG_INFO("INFO: recovering NoFDB\n");
  Status status;

  if (options_.nofdb_force_fresh) {
    NOFDB_LOG_INFO("INFO: force fresh NoFDB raw-device metadata\n");
    status = manifest_->Reset();
    if (!status.ok()) {
      NOFDB_LOG_ERROR("manifest fresh reset fail\n");
      return status;
    }

    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      status = wal_man_[i]->ResetAllForFreshOpen();
      if (!status.ok()) {
        NOFDB_LOG_ERROR("wal fresh reset fail\n");
        return status;
      }
    }

    NoFDBVersionEdit edit;
    status = versions_->LogAndApply(&edit, nullptr);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("fresh version init fail\n");
      return status;
    }
    versions_->SetLastSequence(0);
    RecoverBackgroundFlow();
    return Status::OK();
  }

  uint64_t before = NOFDB_DIAG_TIME_START(clock_);
  NOFDB_LOG_INFO("INFO: recover version begin\n");
  // Recover index structure
  status = versions_->Recover();
  // If there is no version to be recovered, we assume there is no valid DB.
  // TODO: Do what operation?
  if (!status.ok()) {
    NOFDB_LOG_ERROR("version recover fail\n");
    return status;
    // TODO: this is not enough when version is corrupt, 
    // then device WILL be reset, but metadata still points to corrupt.
  }
  NOFDB_LOG_INFO("INFO: recover version end\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  if(NoFDBConfig::print_breakdown_recover_time){
    std::cerr << "version and manifest recover_time(us): " << clock_->NowMicros() - before << std::endl;
  }
#endif

  // TODO: currently this still writes a new version... 
  // if not an identical one.
  if (options_.error_if_exists) {
    return Status::InvalidArgument("DB already exists");
  }

  // Recover WAL and MVCC
  {
    before = NOFDB_DIAG_TIME_START(clock_);
    NOFDB_LOG_INFO("INFO: recover wal begin\n");
    SequenceNumber old_seq;
    for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
      status = wal_man_[i]->Recover(mem_[i], &old_seq);
    }
    if (!status.ok()) {
      NOFDB_LOG_INFO("INFO: recover wal fail\n");
      return status;
    }
    versions_->SetLastSequence(old_seq);
    NOFDB_LOG_INFO("INFO: recover wal end\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    if(NoFDBConfig::print_breakdown_recover_time){
      std::cerr << "wal recover_time(us): " << clock_->NowMicros() - before << std::endl;
    }
#endif
  }

  // Recover flow
  RecoverBackgroundFlow();
  return status;
}

Status NoFDBImpl::Open(
    const DBOptions& db_options, const std::string& name,
    const std::vector<ColumnFamilyDescriptor>& column_families,
    std::vector<ColumnFamilyHandle*>* handles, DB** dbptr,
    const bool seq_per_batch, const bool batch_per_txn) 
{
  Status status;
  // check options
  status = ValidateOptions(db_options);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Invalid options for NoFDB\n");
    return status;
  }
  // Do not support column families, just clear them
  handles->clear();

  // Set write buffer size to an acceptable level
  size_t max_write_buffer_size = NoFDBConfig::max_write_buffer_size;
  for (auto cf : column_families) {
    max_write_buffer_size =
        std::max(max_write_buffer_size, cf.options.write_buffer_size);
  }

  NoFDBImpl* impl = new NoFDBImpl(db_options, name);

  // TODO: set whoami
  impl->SetWhoami(db_options.whoami);
  // initiated nof connection
  status = impl->InitNoFInitiator("NoFDB");
  NOFDB_LOG_INFO("nof_initiator_ success\n");

  // Divide device and recover/create components
  status = impl->InitDB(db_options, max_write_buffer_size);
  if (!status.ok()) {
    return status;
  }

  // Lock to ensure we are master of NoFDB, not bg threads
  impl->mutex_.Lock();
  status = impl->Recover();
  impl->mutex_.Unlock();

  // Return DB or null based on state
  if (status.ok()) {
    *dbptr = reinterpret_cast<DB*>(impl);
  } else {
    delete impl;
  }
  return status;
}

bool NoFDBImpl::AnyFlushScheduled() 
{
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    if (bg_flush_scheduled_[i]) {
      return true;
    }
  }
  return false;
}

bool NoFDBImpl::AnyLNCompactionScheduled(){
  for(uint64_t i = 0; i < NoFDBConfig::backgroud_thread_num; i++){
    if(this->bg_compaction_scheduled_[i]){
      return true;
    }
  }
  return false;
}

int NoFDBImpl::GetLNCompactionNumber(){
  for(uint64_t i = 0; i < NoFDBConfig::backgroud_thread_num; i++){
    if(!this->bg_compaction_scheduled_[i]){
      return i;
    }
  }
  return -1;
}

void NoFDBImpl::SetLNCompactionNumberFalse(int number){
  this->bg_compaction_scheduled_[number] = false;
}

void NoFDBImpl::SetLNCompactionNumberTrue(int number){
  this->bg_compaction_scheduled_[number] = true;
}

Status NoFDBImpl::Close() {
  NOFDB_LOG_INFO("INFO: Closing: waiting for background jobs to finish\n");
  StopQueuedForegroundWorkers();
  mutex_.Lock();
  while (bg_compaction_l0_scheduled_ || AnyLNCompactionScheduled() ||
         AnyFlushScheduled()) {
    shutdown_ = true;
    printf("busy, wait before closing\n");
    if (bg_compaction_l0_scheduled_) {
      bg_work_l0_finished_signal_.Wait();
    }
    if (AnyLNCompactionScheduled()) {
      bg_work_finished_signal_.Wait();
    }
    if (AnyFlushScheduled()) {
      bg_flush_work_finished_signal_.Wait();
    }
  }
  mutex_.Unlock();
  NOFDB_LOG_ERROR("ERROR: Closing: Not implemented\n");
  return Status::OK();
}

Status NoFDBImpl::DestroyDB(const std::string& dbname,
                              const Options& options) 
{
  // Destroy "all files" from the DB. Since we do not use multitenancy, we
  // might as well reset the device.
  Status status;
  NoFDBImpl* impl = new NoFDBImpl(options, dbname);
  NOFDB_LOG_INFO("INFO: Attemtping to destroy DB...\n");
  impl->nof_initiator_->shutdown();

  // TODO: Delete DB files?

  NOFDB_LOG_INFO("INFO: NoFDB has been destroyed\n");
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
