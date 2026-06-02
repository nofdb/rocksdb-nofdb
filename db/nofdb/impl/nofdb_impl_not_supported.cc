#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

Iterator* NoFDBImpl::NewIterator(const ReadOptions& options,
                                   ColumnFamilyHandle* column_family) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return NULL;
}

Status NoFDBImpl::Merge(const WriteOptions& options,
                          ColumnFamilyHandle* column_family, const Slice& key,
                          const Slice& value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::OK();
}

int NoFDBImpl::MaxMemCompactionLevel(ColumnFamilyHandle* column_family) {
  NOFDB_LOG_INFO("Not implemented\n");
  return 0;
}

int NoFDBImpl::Level0StopWriteTrigger(ColumnFamilyHandle* column_family) {
  NOFDB_LOG_INFO("Not implemented\n");
  return 0;
}

const Snapshot* NoFDBImpl::GetSnapshot() { return nullptr; }

void NoFDBImpl::ReleaseSnapshot(const Snapshot* snapshot) {}

Status NoFDBImpl::GetMergeOperands(
    const ReadOptions& options, ColumnFamilyHandle* column_family,
    const Slice& key, PinnableSlice* merge_operands,
    GetMergeOperandsOptions* get_merge_operands_options,
    int* number_of_operands) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

std::vector<Status> NoFDBImpl::MultiGet(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_family,
    const std::vector<Slice>& keys, std::vector<std::string>* values) {
  std::vector<Status> test;
  NOFDB_LOG_ERROR("Not implemented\n");
  return test;
}
std::vector<Status> NoFDBImpl::MultiGet(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_family,
    const std::vector<Slice>& keys, std::vector<std::string>* values,
    std::vector<std::string>* timestamps) {
  std::vector<Status> test;
  NOFDB_LOG_ERROR("Not implemented\n");
  return test;
}

Status NoFDBImpl::SingleDelete(const WriteOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice& key, const Slice& ts) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::SingleDelete(const WriteOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice& key) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::Put(const WriteOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        const Slice& value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported("Column families not supported");
}

Status NoFDBImpl::Put(const WriteOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        const Slice& ts, const Slice& value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported("Column families not supported");
}

Status NoFDBImpl::Delete(const WriteOptions& options,
                           ColumnFamilyHandle* column_family,
                           const Slice& key) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported("Column families not supported");
}

Status NoFDBImpl::Delete(const WriteOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           const Slice& ts) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported("Column families not supported");
}

Status NoFDBImpl::Get(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        PinnableSlice* value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported("Column families not supported");
}

Status NoFDBImpl::NewIterators(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families,
    std::vector<Iterator*>* iterators) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
bool NoFDBImpl::GetProperty(ColumnFamilyHandle* column_family,
                              const Slice& property, std::string* value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return false;
}
bool NoFDBImpl::GetMapProperty(ColumnFamilyHandle* column_family,
                                 const Slice& property,
                                 std::map<std::string, std::string>* value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return false;
}
bool NoFDBImpl::GetIntProperty(ColumnFamilyHandle* column_family,
                                 const Slice& property, uint64_t* value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return false;
}
bool NoFDBImpl::GetAggregatedIntProperty(const Slice& property,
                                           uint64_t* aggregated_value) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return false;
};
Status NoFDBImpl::GetApproximateSizes(const SizeApproximationOptions& options,
                                        ColumnFamilyHandle* column_family,
                                        const Range* range, int n,
                                        uint64_t* sizes) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
};
void NoFDBImpl::GetApproximateMemTableStats(ColumnFamilyHandle* column_family,
                                              const Range& range,
                                              uint64_t* const count,
                                              uint64_t* const size){};
Status NoFDBImpl::CompactRange(const CompactRangeOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice* begin, const Slice* end) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
};
Status NoFDBImpl::SetDBOptions(
    const std::unordered_map<std::string, std::string>& options_map) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::CompactFiles(
    const CompactionOptions& compact_options, ColumnFamilyHandle* column_family,
    const std::vector<std::string>& input_file_names, const int output_level,
    const int output_path_id, std::vector<std::string>* const output_file_names,
    CompactionJobInfo* compaction_job_info) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::PauseBackgroundWork() {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::ContinueBackgroundWork() {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::EnableAutoCompaction(
    const std::vector<ColumnFamilyHandle*>& column_family_handles) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
void NoFDBImpl::EnableManualCompaction() {
  NOFDB_LOG_ERROR("Not implemented\n");
}
void NoFDBImpl::DisableManualCompaction() {
  NOFDB_LOG_ERROR("Not implemented\n");
}

Status NoFDBImpl::Flush(const FlushOptions& options,
                          ColumnFamilyHandle* column_family) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::Flush(
    const FlushOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::SyncWAL() {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::DisableFileDeletions() {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::IncreaseFullHistoryTsLow(ColumnFamilyHandle* column_family,
                                             std::string ts_low) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetFullHistoryTsLow(ColumnFamilyHandle* column_family,
                                        std::string* ts_low) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::EnableFileDeletions(bool force) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetLiveFiles(std::vector<std::string>&,
                                 uint64_t* manifest_file_size,
                                 bool flush_memtable) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::GetSortedWalFiles(VectorLogPtr& files) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::GetCurrentWalFile(
    std::unique_ptr<LogFile>* current_log_file) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::GetCreationTimeOfOldestFile(uint64_t* creation_time) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetUpdatesSince(
    SequenceNumber seq_number, std::unique_ptr<TransactionLogIterator>* iter,
    const TransactionLogIterator::ReadOptions& read_options) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::DeleteFile(std::string name) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetLiveFilesChecksumInfo(FileChecksumList* checksum_list) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetLiveFilesStorageInfo(
    const LiveFilesStorageInfoOptions& opts,
    std::vector<LiveFileStorageInfo>* files) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::IngestExternalFile(
    ColumnFamilyHandle* column_family,
    const std::vector<std::string>& external_files,
    const IngestExternalFileOptions& ingestion_options) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::IngestExternalFiles(
    const std::vector<IngestExternalFileArg>& args) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::CreateColumnFamilyWithImport(
    const ColumnFamilyOptions& options, const std::string& column_family_name,
    const ImportColumnFamilyOptions& import_options,
    const ExportImportFilesMetaData& metadata, ColumnFamilyHandle** handle) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::VerifyChecksum(const ReadOptions& /*read_options*/) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetDbIdentity(std::string& identity) const {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

Status NoFDBImpl::GetDbSessionId(std::string& session_id) const {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

ColumnFamilyHandle* NoFDBImpl::DefaultColumnFamily() const {
  NOFDB_LOG_ERROR("Not implemented\n");
  return NULL;
}

Status NoFDBImpl::GetPropertiesOfAllTables(ColumnFamilyHandle* column_family,
                                             TablePropertiesCollection* props) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}
Status NoFDBImpl::GetPropertiesOfTablesInRange(
    ColumnFamilyHandle* column_family, const Range* range, std::size_t n,
    TablePropertiesCollection* props) {
  NOFDB_LOG_ERROR("Not implemented\n");
  return Status::NotSupported();
}

}  // namespace ROCKSDB_NAMESPACE