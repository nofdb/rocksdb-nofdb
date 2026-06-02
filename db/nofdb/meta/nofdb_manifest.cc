#include "db/nofdb/meta/nofdb_manifest.h"


#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/coding.h"
#include "nofdb_manifest.h"

namespace ROCKSDB_NAMESPACE {

static constexpr const char* current_preamble = "CURRENT:";
static constexpr const size_t current_preamble_size = strlen(current_preamble);

NoFDBManifest::NoFDBManifest(const NOFLOG::DeviceInfo& info, const uint64_t min_lba, const uint64_t max_lba, NoFClient* nof_client)
    : _manifest_start(max_lba),
      _manifest_blocks(0),
      _manifest_start_new(0),
      _manifest_blocks_new(0),
      _deleted_range_begin(min_lba),
      _deleted_range_blocks(0),
      _log(nof_client, info, min_lba, max_lba),
      _committer(&_log, info, true),
      _min_lba(min_lba),
      _max_lba(max_lba),
      _lba_size(info.lba_size){
  assert(_max_lba < info.lba_cap);
  assert(_min_lba < _max_lba);
}


NoFDBManifest::~NoFDBManifest() {}

Status NoFDBManifest::NewManifest(const Slice& record) {
  if (!_committer.SpaceEnough(record)) {
    NOFDB_LOG_ERROR(
        "ERROR: Manifest: Not enough space: needed %lu available %lu\n",
        record.size() / _lba_size, _log.SpaceAvailable() / _lba_size);
    return Status::NoSpace();
  }
  _manifest_start_new = _log.GetWriteHead();
  Status status = _committer.SafeCommit(record, &_manifest_blocks_new, false);
  return status;
}

Status NoFDBManifest::SetCurrent() {
  Status status;

  uint64_t delete_blocks = _deleted_range_blocks;
  if (delete_blocks != 0) {
    status = FromStatus(_log.ConsumeTail(_deleted_range_begin, _deleted_range_begin + delete_blocks));
    if (!status.ok()) {
      NOFDB_LOG_ERROR("ERROR: Manifest: Error consuming tail %lu %lu %lu\n",
                      _log.GetWriteTail(), _deleted_range_begin, delete_blocks);
    }
    _deleted_range_blocks -= delete_blocks;
  }

  _deleted_range_begin = _log.GetWriteTail();
  if(_manifest_blocks != 0){
    _deleted_range_blocks += _manifest_blocks + 1;
  }
  std::string current_name = current_preamble;
  PutFixed64(&current_name, _manifest_start_new);
  PutFixed64(&current_name, _manifest_blocks_new);
  PutFixed64(&current_name, _deleted_range_begin);
  PutFixed64(&current_name, _deleted_range_blocks);

  status = _committer.SafeCommit(Slice(current_name), nullptr, true);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Failed setting current\n");
    return status;
  }
  _manifest_start = _manifest_start_new;
  _manifest_blocks = _manifest_blocks_new;
  return status;
}

Status NoFDBManifest::TryParseCurrent(uint64_t slba, uint64_t* start_manifest,
                                      uint64_t* end_manifest,
                                      uint64_t* start_manifest_delete,
                                      uint64_t* end_manifest_delete,
                                      NofCommitReader& reader) {
  Slice potential;
  _committer.GetCommitReader(0, slba, slba + 1, &reader);
  if (!_committer.SeekCommitReader(reader, &potential)) {
    return Status::Corruption("CURRENT", "Invalid block");
  }
  if (potential.size() < current_preamble_size) {
    return Status::Corruption("CURRENT", "Header too small");
  }
  if (memcmp(potential.data(), current_preamble, current_preamble_size) != 0) {
    return Status::Corruption("CURRENT", "Broken header");
  }
  const char* current_text_header = potential.data() + current_preamble_size;
  Slice current_text_header_slice(current_text_header, sizeof(uint64_t) * 4 + 1);
  if (!(GetFixed64(&current_text_header_slice, start_manifest) &&
        GetFixed64(&current_text_header_slice, end_manifest) &&
        GetFixed64(&current_text_header_slice, start_manifest_delete) &&
        GetFixed64(&current_text_header_slice, end_manifest_delete))) {
    return Status::Corruption("CURRENT", "Corrupt pointers");
  }
  if (*start_manifest < _min_lba || *start_manifest > _max_lba ||
      *end_manifest > (_max_lba - _min_lba)) {
    return Status::Corruption("CURRENT", "Invalid pointers");
  }
  return Status::OK();
}

Status NoFDBManifest::RecoverLog(){
  Status status = Status::OK();
  NOFDB_LOG_DEBUG("DEBUG: Recovering Manifest log pointers\n");
  Slice record;
  NofCommitReaderString reader;
  
  std::string commit_string;
  status = FromStatus(_log.ReadAllForce(commit_string));
  if (!status.ok()) {
    return status;
  }
  uint64_t write_head = this->_min_lba;
  uint64_t write_tail = this->_min_lba;
  for(uint64_t i = 0; i < _max_lba - _min_lba; i++){
    const char* block_now = commit_string.data() + i * _lba_size;
    uint64_t flag_tag = DecodeFixed64(block_now);
    if(flag_tag == 0xffffaaaa){
      uint64_t current_addr = i == 0 ? _max_lba - 1 : i - 1;
      const char* current_block = commit_string.data() + current_addr * _lba_size + kNofHeaderSize + current_preamble_size;
      Slice current_block_slice(current_block, sizeof(uint64_t) * 4 + 1);
      GetFixed64(&current_block_slice, &write_tail);
      GetFixed64(&current_block_slice, &write_tail);
      GetFixed64(&current_block_slice, &write_tail);
      write_head = _min_lba + i;
      break;
    }
  }
  printf("recover: before head %lu before tail %lu\n", _log.GetWriteHead(), _log.GetWriteTail());
  status = FromStatus(_log.RecoverPointers(write_head, write_tail));
  printf("recover: after_head %lu after_tail %lu\n", _log.GetWriteHead(), _log.GetWriteTail());
  return status;
}

Status NoFDBManifest::TryGetCurrent(uint64_t* start_manifest,
                                    uint64_t* end_manifest,
                                    uint64_t* start_manifest_delete,
                                    uint64_t* end_manifest_delete) {
  if (_log.Empty()) {
    *start_manifest = *end_manifest = 0;
    return Status::NotFound("No current when empty");
  }
  bool found = false;
  NofCommitReader reader;
  uint64_t slba = _log.GetWriteHead() == _min_lba ? _max_lba - 1 : _log.GetWriteHead() - 1;
  for (; slba != _log.GetWriteTail(); slba = slba == _min_lba ? _max_lba - 1 : slba - 1) {
    if (TryParseCurrent(slba, start_manifest, end_manifest,
                        start_manifest_delete, end_manifest_delete, reader).ok()) {
      found = true;
      break;
    }
  }
  _committer.CloseCommit(reader);
  if (!found) {
    return Status::NotFound("Did not find a valid CURRENT");
  }
  return Status::OK();
}

Status NoFDBManifest::Recover() {
  Status status = Status::OK();
  status = RecoverLog();
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Failed to recover\n");
    return status;
  }
  status = TryGetCurrent(&_manifest_start, &_manifest_blocks, &_deleted_range_begin, &_deleted_range_blocks);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Failed to get current\n");
    return status;
  }
  return status;
}

Status NoFDBManifest::Reset() {
  Status status = FromStatus(_log.ResetAll());
  _deleted_range_begin = _min_lba;
  _deleted_range_blocks = 0;
  _manifest_start = _max_lba;
  _manifest_blocks = 0;
  _manifest_start_new = 0;
  _manifest_blocks_new = 0;
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Failed to reset\n");
  }
  return status;
}

Status NoFDBManifest::ValidateManifestPointers() const {
  const uint64_t write_head = _log.GetWriteHead();
  const uint64_t write_tail = _log.GetWriteTail();
  if (write_head > write_tail) {
    if (_manifest_start > write_head ||
        _manifest_start + _manifest_blocks > write_head ||
        _manifest_start < write_tail ||
        _manifest_start + _manifest_blocks < write_tail) {
      return Status::Corruption("manifest pointers");
    }
  } else {
    if ((_manifest_start > write_head && _manifest_start < write_tail) ||
        (_manifest_start + _manifest_blocks > write_head &&
         _manifest_start + _manifest_blocks < write_tail)) {
      return Status::Corruption("manifest pointers");
    }
  }
  return Status::OK();
}

Status NoFDBManifest::ReadManifest(std::string* manifest) {
  NOFDB_LOG_INFO("INFO: Recovery: Reading manifest\n");
  Status status = ValidateManifestPointers();
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Invalid pointers\n");
    return status;
  }
  if (_manifest_blocks == 0) {
    NOFDB_LOG_ERROR("ERROR: Manifest: No blocks?\n");
    return Status::IOError();
  }

  Slice record;
  NofCommitReader reader;
  status = _committer.GetCommitReader(0, _manifest_start, _manifest_start + _manifest_blocks, &reader);
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: Manifest: Could not get a reader\n");
    return status;
  }
  while (_committer.SeekCommitReader(reader, &record)) {
    manifest->append(record.ToString());
  }
  _committer.CloseCommit(reader);
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
