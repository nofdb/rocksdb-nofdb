#ifndef NOFDB_IMPL_H
#define NOFDB_IMPL_H

#ifndef ROCKSDB_PLATFORM_POSIX
#define ROCKSDB_PLATFORM_POSIX
#endif

#include <array>
#include <atomic>
#include <deque>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "port/port.h"

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/foreground/nofdb_foreground_epoch.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/foreground/nofdb_foreground_queue.h"
#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/foreground/nofdb_foreground_routing.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_set.h"

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/wal_buffer/nofdb_wal_buffer_page.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "db/nofdb/io/nof_io_engine_stats.h"
#include "db/nofdb/io/nof_initiator.h"
#include "db/nofdb/read/nofdb_foreground_read.h"
#include "db/nofdb/read/nofdb_read_kv_cache.h"

#include "options/cf_options.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/transaction_log.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBBackgroundService;
class NoFDBBackgroundWorker;
class NoFDBFlushEpochTask;
class NoFDBWALReclaimTask;

struct NoFDBWriteByteStats {
  uint64_t client_write_bytes = 0;
  uint64_t wal_write_bytes = 0;
  uint64_t flush_write_bytes = 0;
  uint64_t compaction_write_bytes = 0;
  uint64_t all_disk_write_bytes = 0;

  double WriteAmplification() const {
    if (client_write_bytes == 0) {
      return 0.0;
    }
    return static_cast<double>(all_disk_write_bytes) /
           static_cast<double>(client_write_bytes);
  }
};

struct NoFDBWALBufferStats {
  bool enabled = false;
  uint64_t records_buffered = 0;
  uint64_t client_payload_bytes = 0;
  uint64_t pages_sealed = 0;
  uint64_t pages_submitted = 0;
  uint64_t pages_completed = 0;
  uint64_t pages_failed = 0;
};

struct NoFDBForegroundWriteTrace {
  bool enabled = false;
  uint32_t batch_records = 0;
  uint64_t aligned_wal_bytes = 0;
  uint64_t queue_wait_us = 0;
  uint64_t batch_wait_us = 0;
  uint64_t wal_size_us = 0;
  uint64_t prepare_target_us = 0;
  uint64_t sequence_assign_us = 0;
  uint64_t wal_submit_us = 0;
  uint64_t memtable_apply_us = 0;
  uint64_t wal_wait_us = 0;
  uint64_t foreground_total_us = 0;
  uint64_t queued_complete_delay_us = 0;

  void Reset() { *this = NoFDBForegroundWriteTrace(); }
};

struct NoFDBRecoveryOpenStats {
  bool force_fresh = false;
  uint64_t open_total_us = 0;
  uint64_t init_nof_us = 0;
  uint64_t init_db_us = 0;
  uint64_t wal_buffer_init_us = 0;
  uint64_t fresh_reset_us = 0;
  uint64_t version_manifest_recover_us = 0;
  uint64_t manifest_recover_us = 0;
  uint64_t runtime_index_rebuild_foreground_us = 0;
  uint64_t runtime_index_rebuild_submit_us = 0;
  uint64_t runtime_index_rebuild_background_us = 0;
  uint64_t runtime_index_rebuild_count = 0;
  bool runtime_index_rebuild_requested = false;
  bool runtime_index_rebuild_done = false;
  uint64_t wal_replay_us = 0;
  uint64_t background_flow_us = 0;
  uint64_t recover_total_us = 0;

  void Reset() { *this = NoFDBRecoveryOpenStats(); }
};

class NoFDBQueuedForegroundTicket {
public:
  bool Valid() const {
    return state_.load(std::memory_order_acquire) != 0;
  }
  bool Completed() const {
    return state_.load(std::memory_order_acquire) == 3;
  }
  const NoFReplicaLatencyBreakdown& nof_replica_latency() const {
    return nof_replica_latency_;
  }
  void EnableReadTrace(bool enabled) {
    read_trace_requested_ = enabled;
    read_ticket_.SetTraceEnabled(enabled);
    if (!enabled) {
      read_trace_snapshot_.Reset();
    }
  }
  void EnableWriteTrace(bool enabled) {
    write_trace_requested_ = enabled;
    if (!enabled) {
      write_trace_snapshot_.Reset();
    }
  }
  const NoFDBForegroundReadTrace& read_trace() const {
    return read_trace_snapshot_;
  }
  const NoFDBForegroundWriteTrace& write_trace() const {
    return write_trace_snapshot_;
  }

private:
  friend class NoFDBImpl;

  enum State : uint8_t {
    kEmpty = 0,
    kQueued = 1,
    kProcessing = 2,
    kCompleted = 3,
  };
  enum Operation : uint8_t {
    kPut = 1,
    kDelete = 2,
    kGet = 3,
  };

  void ResetForPut(uint64_t owner_thread_id, const Slice& key,
                   const Slice& value) {
    op_ = kPut;
    owner_thread_id_ = owner_thread_id;
    key_storage_.assign(key.data(), key.size());
    value_storage_.assign(value.data(), value.size());
    key_ = Slice(key_storage_);
    value_ = Slice(value_storage_);
    read_value_ = nullptr;
    read_trace_requested_ = false;
    read_trace_snapshot_.Reset();
    write_trace_snapshot_.Reset();
    write_trace_snapshot_.enabled = write_trace_requested_;
    sequence_ = 0;
    status_ = Status::OK();
    nof_replica_latency_.Reset();
    state_.store(kQueued, std::memory_order_release);
  }

  void ResetForDelete(uint64_t owner_thread_id, const Slice& key) {
    op_ = kDelete;
    owner_thread_id_ = owner_thread_id;
    key_storage_.assign(key.data(), key.size());
    value_storage_.clear();
    key_ = Slice(key_storage_);
    value_ = Slice();
    read_value_ = nullptr;
    read_trace_requested_ = false;
    read_trace_snapshot_.Reset();
    write_trace_snapshot_.Reset();
    write_trace_snapshot_.enabled = write_trace_requested_;
    sequence_ = 0;
    status_ = Status::OK();
    nof_replica_latency_.Reset();
    state_.store(kQueued, std::memory_order_release);
  }

  void ResetForGet(uint64_t owner_thread_id, const ReadOptions& options,
                   const Slice& key, std::string* value) {
    op_ = kGet;
    owner_thread_id_ = owner_thread_id;
    read_options_ = options;
    key_storage_.assign(key.data(), key.size());
    value_storage_.clear();
    key_ = Slice(key_storage_);
    value_ = Slice();
    read_value_ = value;
    read_trace_snapshot_.Reset();
    read_ticket_.SetTraceEnabled(read_trace_requested_);
    write_trace_snapshot_.Reset();
    sequence_ = 0;
    status_ = Status::OK();
    nof_replica_latency_.Reset();
    state_.store(kQueued, std::memory_order_release);
  }

  void ResetAfterReap() {
    op_ = kPut;
    key_ = Slice();
    value_ = Slice();
    key_storage_.clear();
    value_storage_.clear();
    read_options_ = ReadOptions();
    read_value_ = nullptr;
    owner_thread_id_ = 0;
    sequence_ = 0;
    status_ = Status::OK();
    monitor_queued_ns_ = 0;
    monitor_processing_ns_ = 0;
    monitor_foreground_completed_ns_ = 0;
    nof_replica_latency_.Reset();
    read_trace_requested_ = false;
    read_trace_snapshot_.Reset();
    read_ticket_.SetTraceEnabled(false);
    write_trace_requested_ = false;
    write_trace_snapshot_.Reset();
    state_.store(kEmpty, std::memory_order_release);
  }

  std::atomic<uint8_t> state_{kEmpty};
  Operation op_ = kPut;
  uint64_t owner_thread_id_ = 0;
  ReadOptions read_options_;
  Slice key_;
  Slice value_;
  std::string key_storage_;
  std::string value_storage_;
  std::string* read_value_ = nullptr;
  NoFDBForegroundReadTicket read_ticket_;
  bool read_trace_requested_ = false;
  NoFDBForegroundReadTrace read_trace_snapshot_;
  bool write_trace_requested_ = false;
  NoFDBForegroundWriteTrace write_trace_snapshot_;
  uint64_t sequence_ = 0;
  Status status_;
  uint64_t monitor_queued_ns_ = 0;
  uint64_t monitor_processing_ns_ = 0;
  uint64_t monitor_foreground_completed_ns_ = 0;
  NoFReplicaLatencyBreakdown nof_replica_latency_;
};

using NoFDBOwnerRuntimeTicket = NoFDBQueuedForegroundTicket;

class NoFDBImpl : public DB {
public:
  NoFDBImpl(const DBOptions& options, const std::string& dbname,
            const bool seq_per_batch = false, const bool batch_per_txn = true,
            bool read_only = false);
  NoFDBImpl(const NoFDBImpl&) = delete;
  NoFDBImpl& operator=(const NoFDBImpl&) = delete;

  void PrintStats();
  ~NoFDBImpl() override;

  static Status ValidateOptions(const DBOptions& db_options);

  static Status Open(const DBOptions& db_options, const std::string& name,
                     const std::vector<ColumnFamilyDescriptor>& column_families,
                     std::vector<ColumnFamilyHandle*>* handles, DB** dbptr,
                     const bool seq_per_batch, const bool batch_per_txn);
  
  static Status DestroyDB(const std::string& dbname, const Options& options);

  Status InitNoFInitiator(const std::string dbname);
  void SetWhoami(const node_id_t whoami);
  void SetWhoamiOfCurrentProcess(const node_id_t whoami_of_current_process);

  Status InitDB(const DBOptions& options,
                const size_t memtable_target_size_bytes);
  void RecoverBackgroundFlow();

  virtual Status Close() override;

  // Implementations of the DB interface
  using DB::Put;
  Status Put(const WriteOptions& options, const Slice& key,
    const Slice& value, uint64_t thread_id) override;
  Status Put(const WriteOptions& options, const Slice& key,
             const Slice& value) override;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& value) override;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& ts, const Slice& value) override;

  using DB::Delete;
  Status Delete(const WriteOptions& options, const Slice& key, uint64_t thread_id);
  Status Delete(const WriteOptions&, const Slice& key) override;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key) override;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key, const Slice& ts) override;

  using DB::SingleDelete;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family,
                      const Slice& key) override;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family, const Slice& key,
                      const Slice& ts) override;
  using DB::Merge;
  Status Merge(const WriteOptions& options, ColumnFamilyHandle* column_family,
               const Slice& key, const Slice& value) override;

  using DB::Write;
  Status Write(const WriteOptions& options, WriteBatch* updates) override;
  Status Write(const WriteOptions& options, WriteBatch* updates, uint64_t thread_id) override;
  Status SubmitQueuedPut(const WriteOptions& options, const Slice& key,
                         const Slice& value, uint64_t owner_thread_id,
                         NoFDBQueuedForegroundTicket* ticket);
  Status SubmitQueuedDelete(const WriteOptions& options, const Slice& key,
                            uint64_t owner_thread_id,
                            NoFDBQueuedForegroundTicket* ticket);
  Status CheckQueuedWrite(NoFDBQueuedForegroundTicket* ticket, bool* ready);
  Status WaitQueuedWrite(NoFDBQueuedForegroundTicket* ticket);
  void ReapQueuedWrite(NoFDBQueuedForegroundTicket* ticket);
  uint32_t PollQueuedWrite(uint64_t owner_thread_id, uint32_t budget = 0);
  NoFDBWriteByteStats GetWriteByteStatsForExport();
  NoFIOEngineBreakdownStats GetIOEngineBreakdownStatsForExport(bool reset);
  NoFDBRecoveryOpenStats GetRecoveryOpenStats() const;

  using DB::Get;
  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override;
  Status Get(const ReadOptions& options, const Slice& key,
             uint64_t owner_thread_id, std::string* value);
  Status Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, PinnableSlice* value) override;
  Status Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, PinnableSlice* value,
             std::string* timestamp) override;

  Status SubmitQueuedGet(const ReadOptions& options, const Slice& key,
                         uint64_t owner_thread_id, std::string* value,
                         NoFDBQueuedForegroundTicket* ticket);
  Status CheckQueuedRead(NoFDBQueuedForegroundTicket* ticket, bool* ready);
  Status WaitQueuedRead(NoFDBQueuedForegroundTicket* ticket);
  void ReapQueuedRead(NoFDBQueuedForegroundTicket* ticket);
  uint32_t PollQueuedRead(uint64_t owner_thread_id, uint32_t budget = 0);

  Status SubmitOwnerRuntimePut(const WriteOptions& options, const Slice& key,
                               const Slice& value, uint64_t owner_thread_id,
                               NoFDBOwnerRuntimeTicket* ticket);
  Status SubmitOwnerRuntimeDelete(const WriteOptions& options, const Slice& key,
                                  uint64_t owner_thread_id,
                                  NoFDBOwnerRuntimeTicket* ticket);
  Status SubmitOwnerRuntimeGet(const ReadOptions& options, const Slice& key,
                               uint64_t owner_thread_id, std::string* value,
                               NoFDBOwnerRuntimeTicket* ticket);
  Status CheckOwnerRuntime(NoFDBOwnerRuntimeTicket* ticket, bool* ready);
  void ReapOwnerRuntime(NoFDBOwnerRuntimeTicket* ticket);
  uint32_t PollOwnerRuntime(uint64_t owner_thread_id, uint32_t budget = 0);
  NoFDBForegroundReadStats GetForegroundReadStats() const;

  Status GetMergeOperands(const ReadOptions& options,
                          ColumnFamilyHandle* column_family, const Slice& key,
                          PinnableSlice* merge_operands,
                          GetMergeOperandsOptions* get_merge_operands_options,
                          int* number_of_operands) override;

  using DB::MultiGet;
  virtual std::vector<Status> MultiGet(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_family,
      const std::vector<Slice>& keys,
      std::vector<std::string>* values) override;
  virtual std::vector<Status> MultiGet(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_family,
      const std::vector<Slice>& keys, std::vector<std::string>* values,
      std::vector<std::string>* timestamps) override;

  using DB::NewIterator;
  virtual Iterator* NewIterator(const ReadOptions& options,
                                ColumnFamilyHandle* column_family) override;
  virtual Status NewIterators(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      std::vector<Iterator*>* iterators) override;

  using DB::GetProperty;
  virtual bool GetProperty(ColumnFamilyHandle* column_family,
                           const Slice& property, std::string* value) override;

  using DB::GetMapProperty;
  virtual bool GetMapProperty(
      ColumnFamilyHandle* column_family, const Slice& property,
      std::map<std::string, std::string>* value) override;

  using DB::GetIntProperty;
  virtual bool GetIntProperty(ColumnFamilyHandle* column_family,
                              const Slice& property, uint64_t* value) override;

  using DB::GetAggregatedIntProperty;
  virtual bool GetAggregatedIntProperty(const Slice& property,
                                        uint64_t* aggregated_value) override;

  using DB::GetApproximateSizes;
  virtual Status GetApproximateSizes(const SizeApproximationOptions& options,
                                     ColumnFamilyHandle* column_family,
                                     const Range* range, int n,
                                     uint64_t* sizes) override;

  using DB::GetApproximateMemTableStats;
  virtual void GetApproximateMemTableStats(ColumnFamilyHandle* column_family,
                                           const Range& range,
                                           uint64_t* const count,
                                           uint64_t* const size) override;
  using DB::CompactRange;
  virtual Status CompactRange(const CompactRangeOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice* begin, const Slice* end) override;
  virtual Status SetDBOptions(
      const std::unordered_map<std::string, std::string>& options_map) override;

  using DB::CompactFiles;
  virtual Status CompactFiles(
      const CompactionOptions& compact_options,
      ColumnFamilyHandle* column_family,
      const std::vector<std::string>& input_file_names, const int output_level,
      const int output_path_id = -1,
      std::vector<std::string>* const output_file_names = nullptr,
      CompactionJobInfo* compaction_job_info = nullptr) override;

  virtual Status PauseBackgroundWork() override;
  virtual Status ContinueBackgroundWork() override;
  virtual Status EnableAutoCompaction(
      const std::vector<ColumnFamilyHandle*>& column_family_handles) override;
  virtual void EnableManualCompaction() override;
  virtual void DisableManualCompaction() override;

  using DB::NumberLevels;
  virtual int NumberLevels(ColumnFamilyHandle* column_family) override;

  using DB::MaxMemCompactionLevel;
  virtual int MaxMemCompactionLevel(ColumnFamilyHandle* column_family) override;

  using DB::Level0StopWriteTrigger;
  virtual int Level0StopWriteTrigger(
      ColumnFamilyHandle* column_family) override;
  virtual const std::string& GetName() const override;
  virtual Env* GetEnv() const override;

  using DB::GetOptions;
  virtual Options GetOptions(ColumnFamilyHandle* column_family) const override;

  using DB::GetDBOptions;
  virtual DBOptions GetDBOptions() const override;

  using DB::Flush;
  virtual Status Flush(const FlushOptions& options,
                       ColumnFamilyHandle* column_family) override;
  virtual Status Flush(
      const FlushOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) override;

  virtual Status SyncWAL() override;

  virtual SequenceNumber GetLatestSequenceNumber() const override;

  virtual Status DisableFileDeletions() override;

  Status IncreaseFullHistoryTsLow(ColumnFamilyHandle* column_family,
                                  std::string ts_low) override;

  Status GetFullHistoryTsLow(ColumnFamilyHandle* column_family,
                             std::string* ts_low) override;

  virtual Status EnableFileDeletions(bool force) override;

  virtual Status GetLiveFiles(std::vector<std::string>&,
                              uint64_t* manifest_file_size,
                              bool flush_memtable = true) override;
  virtual Status GetSortedWalFiles(VectorLogPtr& files) override;
  virtual Status GetCurrentWalFile(
      std::unique_ptr<LogFile>* current_log_file) override;
  virtual Status GetCreationTimeOfOldestFile(uint64_t* creation_time) override;

  virtual Status GetUpdatesSince(
      SequenceNumber seq_number, std::unique_ptr<TransactionLogIterator>* iter,
      const TransactionLogIterator::ReadOptions& read_options =
          TransactionLogIterator::ReadOptions()) override;

  virtual Status DeleteFile(std::string name) override;

  virtual Status GetLiveFilesChecksumInfo(
      FileChecksumList* checksum_list) override;

  virtual Status GetLiveFilesStorageInfo(
      const LiveFilesStorageInfoOptions& opts,
      std::vector<LiveFileStorageInfo>* files) override;

  using DB::IngestExternalFile;
  virtual Status IngestExternalFile(
      ColumnFamilyHandle* column_family,
      const std::vector<std::string>& external_files,
      const IngestExternalFileOptions& ingestion_options) override;

  using DB::IngestExternalFiles;
  virtual Status IngestExternalFiles(
      const std::vector<IngestExternalFileArg>& args) override;

  using DB::CreateColumnFamilyWithImport;
  virtual Status CreateColumnFamilyWithImport(
      const ColumnFamilyOptions& options, const std::string& column_family_name,
      const ImportColumnFamilyOptions& import_options,
      const ExportImportFilesMetaData& metadata,
      ColumnFamilyHandle** handle) override;

  using DB::VerifyChecksum;
  virtual Status VerifyChecksum(const ReadOptions& /*read_options*/) override;

  virtual Status GetDbIdentity(std::string& identity) const override;

  virtual Status GetDbSessionId(std::string& session_id) const override;

  ColumnFamilyHandle* DefaultColumnFamily() const override;

  using DB::GetPropertiesOfAllTables;
  virtual Status GetPropertiesOfAllTables(
      ColumnFamilyHandle* column_family,
      TablePropertiesCollection* props) override;
  virtual Status GetPropertiesOfTablesInRange(
      ColumnFamilyHandle* column_family, const Range* range, std::size_t n,
      TablePropertiesCollection* props) override;

  const Snapshot* GetSnapshot() override;
  void ReleaseSnapshot(const Snapshot* snapshot) override;

	 private:
  friend class NoFDBBackgroundWorker;
  friend class NoFDBBackgroundService;
  friend class NoFDBFlushEpochTask;
  friend class NoFDBL0CompactionTask;
  friend class NoFDBL0ReclaimTask;
  friend class NoFDBLNCompactionTask;
  friend class NoFDBLNReclaimTask;
  friend class NoFDBWALReclaimTask;
  friend class NoFDBBackgroundModuleTestHarness;

  struct ForegroundReadThreadState {
    explicit ForegroundReadThreadState(node_id_t local_io_node)
        : local_read_client(local_io_node) {}

    bool owner_thread_set = false;
    std::thread::id owner_thread;
    NoFClient local_read_client;
    bool local_io_prepared = false;
    std::vector<NoFDBForegroundReadTicket*> active;
  };

  struct ForegroundWriteContext {
    NoFDBForegroundEpochGuard epoch_guard;
    NoFDBMemtable* memtable = nullptr;
    NoFDBWAL* wal = nullptr;
    uint32_t owner_id = 0;
  };

  struct QueuedForegroundOutstandingBatch {
    NoFDBWAL* wal = nullptr;
    NoFDBWALAppendTicket wal_ticket;
    uint64_t batch_id = 0;
    std::array<NoFDBQueuedForegroundTicket*,
               NoFDBConfig::foreground_queue_batch_max_records>
        tickets{};
    std::array<bool, NoFDBConfig::foreground_queue_batch_max_records>
        ticket_completed{};
    uint32_t ticket_count = 0;
    uint32_t completed_count = 0;
    Status mem_status;
    Status wal_status;
    bool wal_ready = false;
    uint64_t submit_begin_ns = 0;
    uint64_t wal_submit_end_ns = 0;
  };

  struct QueuedForegroundPendingBatch {
    std::vector<NoFDBQueuedForegroundTicket*> tickets;
    std::vector<NoFDBPutRecord> records;
    uint64_t estimated_bytes = 0;
    bool backpressured = false;
    size_t sequence_assigned_count = 0;

    bool empty() const { return tickets.empty(); }
    size_t size() const { return tickets.size(); }
    void Reset() {
      tickets.clear();
      records.clear();
      estimated_bytes = 0;
      backpressured = false;
      sequence_assigned_count = 0;
    }
  };

  struct QueuedForegroundWorkerState {
    using Queue = NoFDBBoundedMPMCQueue<
        NoFDBQueuedForegroundTicket*, NoFDBConfig::foreground_queue_capacity>;

    explicit QueuedForegroundWorkerState(uint64_t owner) : owner_thread_id(owner) {}

    uint64_t owner_thread_id = 0;
    Queue queue;
    std::atomic<bool> stop{false};
    std::atomic<bool> started{false};
    std::thread worker;
    std::vector<QueuedForegroundOutstandingBatch> outstanding;
    QueuedForegroundPendingBatch pending_write;
    std::vector<NoFDBQueuedForegroundTicket*> read_outstanding;
    NoFDBQueuedForegroundTicket* deferred_ticket = nullptr;
    uint64_t next_batch_id = 1;
    std::unique_ptr<NoFDBWALBufferPagePool> wal_buffer_pool;
    NoFDBWALBufferPage* wal_buffer_active = nullptr;
    std::deque<NoFDBWALBufferPage*> wal_buffer_sealed;
    std::deque<NoFDBWALBufferPage*> wal_buffer_submitted;
    uint64_t wal_buffer_next_page_id = 1;
    uint32_t wal_buffer_idle_poll_count = 0;
    std::atomic<uint64_t> wal_buffer_records_buffered{0};
    std::atomic<uint64_t> wal_buffer_client_payload_bytes{0};
    std::atomic<uint64_t> wal_buffer_pages_sealed{0};
    std::atomic<uint64_t> wal_buffer_pages_submitted{0};
    std::atomic<uint64_t> wal_buffer_pages_completed{0};
    std::atomic<uint64_t> wal_buffer_pages_failed{0};
    Status fatal_status;
  };

  Status Recover();
  uint64_t AllocateOwnerWriteSequence(NoFDBForegroundOwnerState* owner,
                                      uint64_t count);
  Status SubmitForegroundRead(const ReadOptions& options, const Slice& key,
                              uint64_t thread_id, std::string* value,
                              NoFDBForegroundReadTicket* ticket);
  uint32_t PollForegroundRead(uint64_t thread_id, uint32_t budget = 0);
  Status CheckForegroundRead(NoFDBForegroundReadTicket* ticket, bool* ready);
  Status WaitForegroundRead(NoFDBForegroundReadTicket* ticket);
  void ReapForegroundRead(NoFDBForegroundReadTicket* ticket);
  ForegroundReadThreadState* GetForegroundReadThreadState(uint64_t thread_id);
  Status ValidateForegroundReadThread(ForegroundReadThreadState* state);
  Status PrepareForegroundReadThread(ForegroundReadThreadState* state);
  Status CaptureOwnerPointReadRefs(uint64_t owner_thread_id,
                                   std::vector<NoFDBMemtable*>* memtables,
                                   NoFDBVersion** version,
                                   SequenceNumber* sequence);
  void ReleasePointReadRefs(std::vector<NoFDBMemtable*>* memtables,
                            NoFDBVersion** version);
  bool LookupPointReadMemtables(const ReadOptions& options,
                                const LookupKey& lkey,
                                const std::vector<NoFDBMemtable*>& memtables,
                                std::string* value, Status* status);
  void ReleaseForegroundReadRefs(NoFDBForegroundReadTicket* ticket);
  Status AdvanceForegroundReadTicket(ForegroundReadThreadState* state,
                                NoFDBForegroundReadTicket* ticket);
  Status SubmitForegroundReadForCandidate(ForegroundReadThreadState* state,
                                     NoFDBForegroundReadTicket* ticket,
                                     const NoFDBReadCandidate& candidate);
  Status DecodeForegroundReadCandidate(NoFDBForegroundReadTicket* ticket);
  void CompleteForegroundReadTicket(NoFDBForegroundReadTicket* ticket, Status status,
                               NoFDBForegroundReadSource source);
  static uint64_t ForegroundReadLatencyNowNs();
  void RecordForegroundReadLatency(NoFDBForegroundReadLatencyStage stage,
                                   uint64_t start_ns, uint64_t end_ns);
  NoFDBForegroundOwnerState* GetForegroundOwner(uint32_t owner_id);
  const NoFDBForegroundOwnerState* GetForegroundOwner(uint32_t owner_id) const;
  bool HasSealedMemtableEpochs(uint32_t owner_id) const;
  Status CaptureOwnerWALRefForMemEpoch(NoFDBForegroundOwnerState* owner,
                                       NoFDBWAL* wal);
  Status BuildOwnerWALStateSnapshot(NoFDBWALRecoveredState* state) const;
  Status CaptureOwnerWALStateForMetadata(NoFDBVersionEdit* edit);
  void PublishOwnerForegroundWAL(NoFDBForegroundOwnerState* owner,
                                 NoFDBWAL* wal);
  void PublishOwnerForegroundEpoch(NoFDBForegroundOwnerState* owner);
  Status PrepareForegroundWriteTarget(uint64_t aligned_wal_size,
                                    uint64_t thread_id,
                                    uint32_t owner_id,
                                    ForegroundWriteContext* ctx);
  Status SlowPrepareForegroundWriteTarget(uint64_t aligned_wal_size,
                                        uint64_t thread_id,
                                        uint32_t owner_id,
                                        ForegroundWriteContext* ctx);
  Status RotateOwnerWAL(NoFDBForegroundOwnerState* owner,
                        uint64_t thread_id);
  Status SealOwnerMemtable(NoFDBForegroundOwnerState* owner,
                           uint64_t thread_id);
  Status ResolveTrustedForegroundOwner(uint64_t owner_thread_id,
                                       NoFDBForegroundRoute* route) const;
  Status ResolveSingleOwnerCompatibilityRoute(const char* operation,
                                              uint64_t* owner_thread_id) const;
  Status CurrentBackgroundError() const;
  Status EnsureQueuedForegroundWorkers();
  void StopQueuedForegroundWorkers();
  void QueuedForegroundWorkerLoop(QueuedForegroundWorkerState* state);
  QueuedForegroundWorkerState* GetOwnerRuntimeState(uint64_t owner_thread_id);
  Status AppendOwnerRuntimeWriteTicket(QueuedForegroundWorkerState* state,
                                       NoFDBOwnerRuntimeTicket* ticket);
  bool CompleteQueuedForegroundBatches(QueuedForegroundWorkerState* state);
  Status EnsureQueuedWALBufferRuntime(QueuedForegroundWorkerState* state);
  bool CompleteQueuedBufferedWALPages(QueuedForegroundWorkerState* state);
  Status SubmitSealedBufferedWALPage(QueuedForegroundWorkerState* state,
                                     NoFDBWALBufferPage* page);
  Status SealActiveBufferedWALPage(QueuedForegroundWorkerState* state,
                                   NoFDBWALPageSealReason reason);
  bool MaybeSealIdleBufferedWALPage(QueuedForegroundWorkerState* state);
  Status ProcessQueuedForegroundBufferedWrites(
      QueuedForegroundWorkerState* state, bool* progress);
  bool HasEarlierQueuedWriteForKey(
      const QueuedForegroundWorkerState* state,
      const QueuedForegroundOutstandingBatch& batch,
      uint32_t ticket_index) const;
  bool DrainQueuedForegroundBatch(QueuedForegroundWorkerState* state);
  bool SubmitNextQueuedForegroundRead(QueuedForegroundWorkerState* state);
  bool CompleteQueuedForegroundReads(QueuedForegroundWorkerState* state);
  bool QueuedForegroundPendingBatchFull(
      const QueuedForegroundWorkerState* state) const;
  Status ComputeQueuedForegroundPendingWALSize(
      QueuedForegroundWorkerState* state, uint64_t* aligned_wal_size);
  Status SubmitQueuedForegroundBatch(QueuedForegroundWorkerState* state);
  void CompleteQueuedPendingBatch(QueuedForegroundWorkerState* state,
                                  const Status& status);
  bool FailQueuedForegroundState(QueuedForegroundWorkerState* state,
                                 const Status& status);
  void CompleteQueuedTicket(NoFDBQueuedForegroundTicket* ticket,
                            const Status& status);
  void MaintainReadKVCacheForCompletedWrite(
      NoFDBQueuedForegroundTicket* ticket, const Status& status);

  void PrintCompactionStats();
  void PrintSSTableStats();
  void PrintWALStats();
  void PrintIODistrStats();
  void RequestRuntimeIndexBackgroundRebuild();
  bool TryAdvanceRuntimeIndexBackgroundRebuild(
      uint32_t worker_id, const std::function<bool()>& should_yield);

  // Should remain constant after construction
  const DBOptions options_;
  const std::string name_;
  const InternalKeyComparator internal_comparator_;
  Env* const env_;

  // Should be "constant" after SPDK is initialised.
  std::string layout_string_;
  // MODIFIED: add nof initiator
  NoFInitiator* nof_initiator_;
  std::unique_ptr<NoFDBBackgroundService> background_service_;
  // add whoami
  node_id_t whoami_;
  node_id_t whoami_of_current_process_;
  NoFDBSSTableManager* ss_manager_;
  NoFDBManifest* manifest_;

  std::vector<NoFDBDefaultWALManager*> foreground_wal_managers_;
  NoFDBVersionSet* versions_;
  size_t memtable_target_size_bytes_;
  SpinLock* _lock;
  SpinLock* _lock_imm_and_version_ref;
  SpinLock* _get_and_put_ref;
  NoFDBRecoveryOpenStats recovery_open_stats_;
  std::atomic<bool> runtime_index_rebuild_requested_{false};
  std::atomic<bool> runtime_index_rebuild_running_{false};
  std::atomic<bool> runtime_index_rebuild_done_{false};
  std::atomic<uint64_t> runtime_index_rebuild_background_us_{0};
  std::atomic<uint64_t> runtime_index_rebuild_count_{0};

  // Owner-local foreground write lifecycle state.
  uint32_t foreground_owner_count_{0};
  std::vector<std::unique_ptr<NoFDBForegroundOwnerState>> foreground_owners_;

  // Threading variables
  int low_level_threads_;
  int high_level_threads_;
  uint64_t _nofdb_thread_num;
  // where is this port namespace?
  port::Mutex mutex_;
  port::Mutex meta_mutex_;
  std::atomic<bool> shutdown_;
  std::atomic<bool> read_kv_cache_runtime_enabled_{true};
  bool ReadKVCacheRuntimeEnabled() const {
    return read_kv_cache_runtime_enabled_.load(std::memory_order_acquire);
  }
 public:
  void SetReadKVCacheRuntimeEnabled(bool enabled);
  void ClearReadKVCacheForOwner(uint64_t owner_id, bool reset_stats);
  ReadKVCacheStats GetReadKVCacheStatsForOwner(uint64_t owner_id) const;
  NoFDBWALBufferStats GetWALBufferStatsForOwner(uint64_t owner_id) const;
 private:
  Status bg_error_;
  std::mutex foreground_read_mu_;
  std::vector<std::unique_ptr<ForegroundReadThreadState>> foreground_read_threads_;
  std::mutex queued_foreground_start_mu_;
  std::atomic<bool> queued_foreground_workers_started_{false};
  std::vector<std::unique_ptr<QueuedForegroundWorkerState>>
      queued_foreground_workers_;
  std::vector<std::unique_ptr<QueuedForegroundWorkerState>>
      owner_runtime_states_;
  std::atomic<uint64_t> foreground_read_submitted_{0};
  std::atomic<uint64_t> foreground_read_completed_{0};
  std::atomic<uint64_t> foreground_read_memtable_completed_{0};
  std::atomic<uint64_t> foreground_read_read_kv_cache_completed_{0};
  std::atomic<uint64_t> foreground_read_deleted_index_entry_completed_{0};
  std::atomic<uint64_t> foreground_read_value_io_submitted_{0};
  std::atomic<uint64_t> foreground_read_notfound_{0};
  std::atomic<uint64_t> foreground_read_failed_{0};
  struct AtomicLatencyAggregate {
    std::atomic<uint64_t> count{0};
    std::atomic<uint64_t> total_ns{0};
    std::atomic<uint64_t> max_ns{0};
  };
  std::array<AtomicLatencyAggregate, kNoFDBForegroundReadLatencyStageCount>
      foreground_read_latency_;

  // diagnostics
  SystemClock* const clock_;
  // Determines what we print
  bool print_compaction_stats_{true};
  bool print_ss_stats_{false};
  bool print_wal_stats_{true};
  bool print_io_stats_{false};
  bool print_io_heat_stats_{false};
  TimingCounter put_total_;
  TimingCounter put_wal_;
  TimingCounter put_mem_;
  TimingCounter put_slowdown_;
  TimingCounter put_wait_on_flush_;
  TimingCounter put_wait_on_forced_l0_;
  TimingCounter put_wait_on_WAL_;
  TimingCounter put_create_new_mem_;
};

} // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_IMPL_H
