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
#include "db/nofdb/foreground/nofdb_foreground_queue.h"
#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_set.h"

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/wal/nofdb_wal.h"
#include "db/nofdb/wal/nofdb_wal_manager.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/wal/nofdb_wal_spinlock.h"
#include "db/nofdb/io/nof_io_engine_stats.h"
#include "db/nofdb/io/nof_initiator.h"
#include "db/nofdb/read/nofdb_async_read.h"
#include "db/nofdb/table/nofdb_index_cache.h"
#include "db/nofdb/table/nofdb_global_index_cache.h"
#include "db/nofdb/table/nofdb_flatmap_cache.h"
#include "db/nofdb/table/hotpoint_cache.h"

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

class NoFDBAsyncWriteTicket {
public:
  bool Valid() const { return active_; }

private:
  friend class NoFDBImpl;

  NoFDBWALAppendTicket wal_ticket_;
  NoFDBWAL* wal_ = nullptr;
  NoFDBMemtable* memtable_ = nullptr;
  uint64_t thread_id_ = 0;
  uint8_t stripe_ = 0;
  uint64_t pending_bytes_ = 0;
  Status mem_status_;
  Status wal_status_;
  bool active_ = false;
  bool completed_ = false;
  bool mem_ref_held_ = false;
  bool wal_ready_ = false;
  bool in_async_frontier_ = false;
};

class NoFDBQueuedWriteTicket {
public:
  bool Valid() const {
    return state_.load(std::memory_order_acquire) != 0;
  }
  bool Completed() const {
    return state_.load(std::memory_order_acquire) == 3;
  }

private:
  friend class NoFDBImpl;

  enum State : uint8_t {
    kEmpty = 0,
    kQueued = 1,
    kProcessing = 2,
    kCompleted = 3,
  };

  void ResetForSubmit(uint64_t owner_thread_id, const Slice& key,
                      const Slice& value) {
    owner_thread_id_ = owner_thread_id;
    key_ = key;
    value_ = value;
    status_ = Status::OK();
    state_.store(kQueued, std::memory_order_release);
  }

  void ResetAfterReap() {
    key_ = Slice();
    value_ = Slice();
    owner_thread_id_ = 0;
    status_ = Status::OK();
    state_.store(kEmpty, std::memory_order_release);
  }

  std::atomic<uint8_t> state_{kEmpty};
  uint64_t owner_thread_id_ = 0;
  Slice key_;
  Slice value_;
  Status status_;
};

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

  Status InitDB(const DBOptions& options, const size_t max_write_buffer_size);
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
  Status SubmitAsyncWrite(const WriteOptions& options, WriteBatch* updates,
                          uint64_t thread_id,
                          NoFDBAsyncWriteTicket* ticket);
  Status SubmitAsyncPut(const WriteOptions& options, const Slice& key,
                        const Slice& value, uint64_t thread_id,
                        NoFDBAsyncWriteTicket* ticket);
  Status CheckAsyncWrite(NoFDBAsyncWriteTicket* ticket, bool* ready);
  Status WaitAsyncWrite(NoFDBAsyncWriteTicket* ticket);
  void ReapAsyncWrite(NoFDBAsyncWriteTicket* ticket);
  uint32_t PollAsyncWrite(uint64_t thread_id, uint32_t budget = 0);
  Status SubmitQueuedPut(const WriteOptions& options, const Slice& key,
                         const Slice& value, uint64_t owner_thread_id,
                         NoFDBQueuedWriteTicket* ticket);
  Status CheckQueuedWrite(NoFDBQueuedWriteTicket* ticket, bool* ready);
  Status WaitQueuedWrite(NoFDBQueuedWriteTicket* ticket);
  void ReapQueuedWrite(NoFDBQueuedWriteTicket* ticket);
  uint32_t PollQueuedWrite(uint64_t owner_thread_id, uint32_t budget = 0);
  NoFDBWriteByteStats GetWriteByteStatsForExport();
  NoFIOEngineBreakdownStats GetIOEngineBreakdownStatsForExport(bool reset);

  using DB::Get;
  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override;
  Status Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, PinnableSlice* value) override;
  Status Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, PinnableSlice* value,
             std::string* timestamp) override;

  Status SubmitAsyncGet(const ReadOptions& options, const Slice& key,
                        uint64_t thread_id, std::string* value,
                        NoFDBAsyncReadTicket* ticket);
  uint32_t PollAsyncRead(uint64_t thread_id, uint32_t budget = 0);
  Status CheckAsyncRead(NoFDBAsyncReadTicket* ticket, bool* ready);
  Status WaitAsyncRead(NoFDBAsyncReadTicket* ticket);
  void ReapAsyncRead(NoFDBAsyncReadTicket* ticket);
  NoFDBAsyncReadStats GetAsyncReadStats() const;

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
      
  Iterator* NewIterator(const ReadOptions& options, const Slice& target_key) override;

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

  Status MakeRoomForWrite(size_t size, uint64_t thread_id,
                          uint8_t parallel_number,
                          bool non_blocking_on_pending_refs = false);
  Status MakeRoomForDirectWrite(size_t aligned_wal_size, uint64_t thread_id,
                                uint8_t parallel_number,
                                bool non_blocking_on_pending_refs = false);
  void MaybeScheduleFlush(uint8_t parallel_number);
  bool AnyFlushScheduled();
  bool AnyLNCompactionScheduled();
  int GetLNCompactionNumber();
  void SetLNCompactionNumberFalse(int number);
  void SetLNCompactionNumberTrue(int number);
  void MaybeScheduleCompaction(bool force);
  void MaybeScheduleCompactionL0(bool force = false);
  static void BGFlushWork(void* db);
  static void BGCompactionWork(void* compaction_data);
  static void BGCompactionL0Work(void* db);
  void BackgroundFlushCall(uint8_t parallel_number);
  void BackgroundFlush(uint8_t parallel_number);
  Status FlushL0SSTables(std::vector<SSMetaData>& metas,
                          uint8_t parallel_number,
                          NoFDBMemtable* memtable);
  Status FlushL0SSTables(std::vector<SSMetaData>& metas,
                          uint8_t parallel_number,
                          NoFDBMemtable* memtable,
                          const InternalKeyComparator* icmp,
                          std::vector<SSTableIndexCompressed*>& iterators);
  Status CompactMemtable(uint8_t parallel_number);
  void BackgroundCompactionCall(int number);
  void BackgroundCompaction(int number);
  void BackgroundCompactionL0Call();
  void BackgroundCompactionL0();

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
  struct AsyncWriteThreadState {
    bool owner_thread_set = false;
    bool frontier_poisoned = false;
    std::thread::id owner_thread;
    std::deque<NoFDBAsyncWriteTicket*> frontier;
    Status frontier_status;
    uint64_t next_sequence = 0;
    uint64_t sequence_limit = 0;
  };

  struct AsyncReadThreadState {
    explicit AsyncReadThreadState(node_id_t whoami)
        : local_read_client(whoami) {}

    bool owner_thread_set = false;
    std::thread::id owner_thread;
    NoFClient local_read_client;
    bool local_io_prepared = false;
    std::vector<NoFDBAsyncReadTicket*> active;
  };

  struct Writer;
  struct SealedMemtableEpoch {
    NoFDBMemtable* memtable = nullptr;
    std::vector<NoFDBWAL*> protected_wals;
    std::unique_ptr<NoFDBForegroundEpoch> epoch_state;
    uint64_t mem_epoch_id = 0;
  };

  struct DirectForegroundWriteContext {
    NoFDBForegroundEpochGuard epoch_guard;
    NoFDBMemtable* memtable = nullptr;
    NoFDBWAL* wal = nullptr;
    uint8_t stripe = 0;
  };

  struct QueuedForegroundOutstandingBatch {
    NoFDBWAL* wal = nullptr;
    NoFDBWALAppendTicket wal_ticket;
    std::array<NoFDBQueuedWriteTicket*,
               NoFDBConfig::foreground_queue_batch_max_records>
        tickets{};
    uint32_t ticket_count = 0;
    Status mem_status;
    Status wal_status;
    bool wal_ready = false;
  };

  struct QueuedForegroundWorkerState {
    using Queue = NoFDBBoundedMPMCQueue<
        NoFDBQueuedWriteTicket*, NoFDBConfig::foreground_queue_capacity>;

    explicit QueuedForegroundWorkerState(uint64_t owner) : owner_thread_id(owner) {}

    uint64_t owner_thread_id = 0;
    Queue queue;
    std::atomic<bool> stop{false};
    std::atomic<bool> started{false};
    std::thread worker;
    std::vector<QueuedForegroundOutstandingBatch> outstanding;
    Status fatal_status;
  };

  Status Recover();
  Status RemoveObsoleteZonesL0();
  Status RemoveObsoleteZonesLN();
  AsyncWriteThreadState* GetAsyncWriteThreadState(uint64_t thread_id);
  Status ValidateAsyncWriteThread(AsyncWriteThreadState* state);
  uint64_t AllocateAsyncWriteSequence(AsyncWriteThreadState* state);
  void AdvanceAsyncWriteFrontier(AsyncWriteThreadState* state);
  Status AsyncWriteResult(const NoFDBAsyncWriteTicket& ticket) const;
  AsyncReadThreadState* GetAsyncReadThreadState(uint64_t thread_id);
  Status ValidateAsyncReadThread(AsyncReadThreadState* state);
  Status PrepareAsyncReadThread(AsyncReadThreadState* state);
  void ReleaseAsyncReadRefs(NoFDBAsyncReadTicket* ticket);
  Status AdvanceAsyncReadTicket(AsyncReadThreadState* state,
                                NoFDBAsyncReadTicket* ticket);
  Status SubmitAsyncReadForCandidate(AsyncReadThreadState* state,
                                     NoFDBAsyncReadTicket* ticket,
                                     const NoFDBReadCandidate& candidate);
  Status DecodeAsyncReadCandidate(NoFDBAsyncReadTicket* ticket);
  void CompleteAsyncReadTicket(NoFDBAsyncReadTicket* ticket, Status status,
                               NoFDBAsyncReadSource source);
  bool HasSealedMemtableEpochs(uint8_t parallel_number) const;
  void RefreshImmutableAlias(uint8_t parallel_number);
  void CaptureActiveWALRefsForMemEpoch(uint8_t parallel_number);
  void CaptureWALRefForMemEpoch(uint8_t parallel_number, NoFDBWAL* wal);
  void ReleaseWALRefs(std::vector<NoFDBWAL*>* wal_refs);
  void PublishForegroundWAL(uint8_t parallel_number, uint64_t thread_id,
                            NoFDBWAL* wal);
  void PublishActiveForegroundEpoch(uint8_t parallel_number);
  Status PrepareDirectForegroundPut(uint64_t aligned_wal_size,
                                    uint64_t thread_id,
                                    uint8_t parallel_number,
                                    DirectForegroundWriteContext* ctx);
  Status SlowPrepareDirectForegroundPut(uint64_t aligned_wal_size,
                                        uint64_t thread_id,
                                        uint8_t parallel_number,
                                        DirectForegroundWriteContext* ctx);
  Status RotateDirectWALs(uint8_t parallel_number, uint64_t thread_id);
  Status RotateDirectWALForThread(uint8_t parallel_number,
                                  uint64_t thread_id);
  Status SealActiveMemtableForDirectWrite(uint8_t parallel_number,
                                          uint64_t thread_id);
  Status EnsureQueuedForegroundWorkers();
  void StopQueuedForegroundWorkers();
  void QueuedForegroundWorkerLoop(QueuedForegroundWorkerState* state);
  bool CompleteQueuedForegroundBatches(QueuedForegroundWorkerState* state);
  bool DrainQueuedForegroundBatch(QueuedForegroundWorkerState* state,
                                  std::vector<NoFDBQueuedWriteTicket*>* batch,
                                  std::vector<NoFDBPutRecord>* records,
                                  uint64_t* aligned_wal_size);
  Status SubmitQueuedForegroundBatch(
      QueuedForegroundWorkerState* state,
      const std::vector<NoFDBQueuedWriteTicket*>& batch,
      std::vector<NoFDBPutRecord>* records,
      uint64_t aligned_wal_size);
  void CompleteQueuedTicket(NoFDBQueuedWriteTicket* ticket,
                            const Status& status);

  void PrintCompactionStats();
  void PrintSSTableStats();
  void PrintWALStats();
  void PrintIODistrStats();

  // Should remain constant after construction
  const DBOptions options_;
  const std::string name_;
  const InternalKeyComparator internal_comparator_;
  Env* const env_;

  // Should be "constant" after SPDK is initialised.
  std::string layout_string_;
  // MODIFIED: add nof initiator
  NoFInitiator* nof_initiator_;
  // add whoami
  node_id_t whoami_;
  NoFDBSSTableManager* ss_manager_;
  NoFDBManifest* manifest_;
  NoFDBTableCache* table_cache_;
  NoFDBIndexCache* _index_cache;
  NoFDBGlobalIndexCache* _global_index_cache;
  NoFDBFlatMapCache* _flatmap_cache;
  NoFDBHotPointCache* _hotpoint_cache;

  // MODIFIED: wal_manager_count
  std::array<NoFDBWALManager<NoFDBConfig::wal_count>*, NoFDBConfig::lower_concurrency> wal_man_;
  NoFDBVersionSet* versions_;
  size_t max_write_buffer_size_;
  SpinLock* _lock;
  SpinLock* _lock_imm_and_version_ref;
  SpinLock* _get_and_put_ref;

  // Dynamic data objects, protected by mutex
  std::array<std::array<NoFDBWAL*, NoFDBConfig::nofdb_thread_num>, NoFDBConfig::lower_concurrency> wal_;
  std::array<NoFDBMemtable*, NoFDBConfig::lower_concurrency> mem_;
  std::array<NoFDBMemtable*, NoFDBConfig::lower_concurrency> imm_;
  std::array<std::deque<SealedMemtableEpoch>, NoFDBConfig::lower_concurrency> sealed_mem_epochs_;
  std::array<std::vector<NoFDBWAL*>, NoFDBConfig::lower_concurrency> active_mem_wal_refs_;
  std::array<std::unique_ptr<NoFDBForegroundEpoch>, NoFDBConfig::lower_concurrency> active_foreground_epoch_owner_;
  std::array<std::atomic<NoFDBForegroundEpoch*>, NoFDBConfig::lower_concurrency> active_foreground_epoch_;
  std::array<std::array<std::atomic<NoFDBWAL*>, NoFDBConfig::nofdb_thread_num>, NoFDBConfig::lower_concurrency> foreground_wal_;
  std::array<std::mutex, NoFDBConfig::lower_concurrency> foreground_slow_mu_;
  std::array<uint64_t, NoFDBConfig::lower_concurrency> active_mem_epoch_id_;
  std::array<uint64_t, NoFDBConfig::lower_concurrency> next_mem_epoch_id_;
  std::array<uint64_t, NoFDBConfig::lower_concurrency> active_mem_wal_epoch_count_;
  std::array<uint64_t, NoFDBConfig::lower_concurrency> next_wal_epoch_id_;
  uint8_t writer_striper_{0};

  // Threading variables
  int low_level_threads_;
  int high_level_threads_;
  uint64_t _nofdb_thread_num;
  // where is this port namespace?
  port::Mutex mutex_;
  port::Mutex meta_mutex_;
  port::CondVar bg_work_l0_finished_signal_;
  port::CondVar bg_work_finished_signal_;
  port::CondVar bg_flush_work_finished_signal_;
  port::CondVar bg_compaction_signal_;
  bool bg_compaction_l0_scheduled_;
  //bool bg_compaction_scheduled_;
  std::array<bool, NoFDBConfig::backgroud_thread_num> bg_compaction_scheduled_;
  std::array<bool, NoFDBConfig::lower_concurrency> bg_flush_scheduled_;
  bool shutdown_;
  Status bg_error_;
  bool forced_schedule_;
  std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num> reserved_comp_;
  int reserve_claimed_ = -1;
  std::atomic<uint64_t> _bytes_in_direct_submit{0};
  std::mutex async_write_mu_;
  std::vector<std::unique_ptr<AsyncWriteThreadState>> async_write_threads_;
  std::mutex async_read_mu_;
  std::vector<std::unique_ptr<AsyncReadThreadState>> async_read_threads_;
  std::mutex queued_write_start_mu_;
  std::atomic<bool> queued_write_workers_started_{false};
  std::vector<std::unique_ptr<QueuedForegroundWorkerState>>
      queued_write_workers_;
  std::atomic<uint64_t> async_read_submitted_{0};
  std::atomic<uint64_t> async_read_completed_{0};
  std::atomic<uint64_t> async_read_memtable_completed_{0};
  std::atomic<uint64_t> async_read_cache_value_completed_{0};
  std::atomic<uint64_t> async_read_lower_value_submitted_{0};
  std::atomic<uint64_t> async_read_cold_table_submitted_{0};
  std::atomic<uint64_t> async_read_notfound_{0};
  std::atomic<uint64_t> async_read_failed_{0};

  // diagnostics
  SystemClock* const clock_;
  // Determines what we print
  bool print_compaction_stats_{true};
  bool print_ss_stats_{false};
  bool print_wal_stats_{true};
  bool print_io_stats_{false};
  bool print_io_heat_stats_{false};
  // diag flush
  TimingCounter flush_total_counter_;
  TimingCounter flush_flush_memtable_counter_;
  TimingCounter flush_update_version_counter_;
  TimingCounter flush_reset_wal_counter_;
  // Diag compaction
  std::array<uint64_t, NoFDBConfig::level_count - 1> compactions_;
  TimingCounter put_total_;
  TimingCounter put_wal_;
  TimingCounter put_mem_;
  TimingCounter put_slowdown_;
  TimingCounter put_wait_on_flush_;
  TimingCounter put_wait_on_forced_l0_;
  TimingCounter put_wait_on_WAL_;
  TimingCounter put_create_new_mem_;
  TimingCounter compaction_compaction_L0_total_;
  TimingCounter compaction_reset_L0_counter_;
  TimingCounter compaction_wait_compaction_;
  TimingCounter compaction_pick_compaction_;
  TimingCounter compaction_compaction_;
  TimingCounter compaction_compaction_trivial_;
  TimingCounter compaction_version_edit_;
  TimingCounter compaction_compaction_LN_total_;
  TimingCounter compaction_reset_LN_counter_;
  TimingCounter compaction_wait_compaction_LN_;
  TimingCounter compaction_pick_compaction_LN_;
  TimingCounter compaction_compaction_LN_;
  TimingCounter compaction_compaction_trivial_LN_;
  TimingCounter compaction_version_edit_LN_;
  // Diag compaction internals
  TimingCounter compaction_setup_perf_counter_;
  TimingCounter compaction_k_merge_perf_counter_;
  TimingCounter compaction_flush_perf_counter_;
  TimingCounter compaction_breakdown_perf_counter_;
};

struct FlushData {
  NoFDBImpl* db_;
  uint8_t parallel_number_;
  FlushData(NoFDBImpl* db, uint8_t parallel_number) : db_(db), parallel_number_(parallel_number){}
};

struct CompactionData{
    NoFDBImpl* _db;
    int _number;
    CompactionData(NoFDBImpl* db, int number) : _db(db), _number(number){}
};

} // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_IMPL_H
