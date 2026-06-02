#pragma once
#ifndef NOFDB_COMMITER_H
#define NOFDB_COMMITER_H

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/space/nof_log.h"
#include "db/nofdb/space/nof_append_log.h"
#include "db/nofdb/space/nof_log_buffer.h"
#include "db/nofdb/space/nof_log_status.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

#define KHeaderWAL (2 + 4 + 4 + 8) //sync + version + crc + length
#define KHeaderEntry (8 + 8) //length + sequence_nr

// prepended Zns for namespaces issues
enum class NofRecordType : uint32_t {
  // All types that we do not support are coalesced to invalid
  kInvalid = 0,
  kFullType = 1,

  // for fragments
  kFirstType = 2,
  kMiddleType = 3,
  kLastType = 4
};
// Header is checksum (4 bytes), length (3 bytes), type (1 byte).
static const uint32_t kNofHeaderSize = 4 + 3 + 1;
static const uint32_t kNofRecordTypeLast =
    static_cast<uint32_t>(NofRecordType::kLastType) + 1;
static_assert(kNofRecordTypeLast == 5);

struct NofCommitReader {
  uint64_t commit_start;
  uint64_t commit_end;
  uint64_t commit_ptr;
  uint8_t reader_nr;
  std::string scratch;
};

struct NofCommitReaderString {
  uint64_t commit_start;
  uint64_t commit_end;
  uint64_t commit_ptr;
  std::string* in;
  std::string scratch;
};

/**
 * @brief ZnsCommiter is a helper class that can be used for persistent commits
 * in a log. It requires external synchronisation and verification!
 */
class NofCommitter {
 public:
  NofCommitter(NOFLOG::NOFLog* log, const NOFLOG::DeviceInfo& info, bool keep_buffer);
  // No copying or implicits
  NofCommitter(const NofCommitter&) = delete;
  NofCommitter& operator=(const NofCommitter&) = delete;
  ~NofCommitter();

  size_t SpaceNeeded(size_t data_size) const;
  bool SpaceEnough(size_t size) const;
  bool WalSpaceEnough(size_t size) const;
  bool SpaceEnough(const Slice& data) const;
  Status CommitToCharArray(const Slice& in, char** out);
  Status Commit(const Slice& data, uint64_t* lbas = nullptr, bool add_flag = false);
  Status SafeCommit(const Slice& data, uint64_t* lbas = nullptr, bool add_flag = false);

  // Get the commit
  Status GetCommitReader(uint8_t reader_number, uint64_t begin, uint64_t end,
                         NofCommitReader* reader);
  // Can not be called without first getting the commit
  bool SeekCommitReader(NofCommitReader& reader, Slice* record);
  // Can not be called without first getting the commit
  bool CloseCommit(NofCommitReader& reader);

  Status GetCommitReaderString(std::string* in, NofCommitReaderString* reader);
  bool SeekCommitReaderString(NofCommitReaderString& reader, Slice* record);
  bool WALSeekCommitReaderString(NofCommitReaderString& reader, Slice* record, uint32_t& version, uint64_t wal_buffer_size, bool* is_recover = nullptr);
  bool CloseCommitString(NofCommitReaderString& reader);

  //TODO: Remove?
  // Clears buffer if it is filled.
  void ClearBuffer() {
    // buffer_.FreeBuffer();
  }

 private:
  const uint64_t _lba_size;
  const uint8_t _number_of_readers;
  NOFLOG::NOFLog* _log;
  
  // amortise copying
  NOFLOG::NOFLogBuffer** _read_buffer;
  NOFLOG::NOFLogBuffer _write_buffer;
  bool _keep_buffer;
  
  // CRC
  std::array<uint32_t, kNofRecordTypeLast + 1> _type_crc;
};

}  // namespace ROCKSDB_NAMESPACE
#endif
