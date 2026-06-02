#include "db/nofdb/wal/nofdb_committer.h"

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/write_batch_internal.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/write_batch.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "nofdb_committer.h"

// TODO: This file requires a refactor, test and general cleanup.
// There are errors/possible corruptions in this code.

namespace ROCKSDB_NAMESPACE {
static void InitTypeCrc(
    std::array<uint32_t, kNofRecordTypeLast + 1>& type_crc) {
  for (uint32_t i = 0; i < type_crc.size(); i++) {
    char t = static_cast<char>(i);
    type_crc[i] = crc32c::Value(&t, 1);
  }
}

NofCommitter::NofCommitter(NOFLOG::NOFLog* log, const NOFLOG::DeviceInfo& info,
                               bool keep_buffer)
    : _lba_size(info.lba_size),
      _number_of_readers(log->GetNumberOfReaders()),
      _log(log),
      _read_buffer(nullptr),
      _write_buffer(0, info.lba_size),
      _keep_buffer(keep_buffer) {
  InitTypeCrc(_type_crc);
  _read_buffer = new NOFLOG::NOFLogBuffer*[_number_of_readers];
  for (uint8_t i = 0; i < _number_of_readers; i++) {
    _read_buffer[i] = new NOFLOG::NOFLogBuffer(0, _lba_size);
  }
}

NofCommitter::~NofCommitter() {
  for (uint8_t i = 0; i < _number_of_readers; i++) {
    delete _read_buffer[i];
  }
  delete[] _read_buffer;
}

size_t NofCommitter::SpaceNeeded(size_t data_size) const {
  size_t block_data_capacity = _lba_size - kNofHeaderSize;
  if (block_data_capacity <= 0) {
    return 0; 
  }
  size_t fragcount = (data_size + block_data_capacity - 1) / block_data_capacity;
  size_t size_needed = fragcount * kNofHeaderSize + data_size;
  size_needed = ((size_needed + _lba_size - 1) / _lba_size) * _lba_size;
  return size_needed;
}

bool NofCommitter::SpaceEnough(size_t size) const {
  return _log->SpaceLeft(SpaceNeeded(size));
}

bool NofCommitter::WalSpaceEnough(size_t size) const {
  return _log->SpaceLeft(size, false);
}

bool NofCommitter::SpaceEnough(const Slice& data) const {
  return SpaceEnough(data.size());
}

Status NofCommitter::CommitToCharArray(const Slice& in, char** out) {
  assert(out != nullptr);
  Status status = Status::OK();
  const char* ptr = in.data();
  size_t walker = 0;
  size_t left = in.size();

  size_t size_needed = SpaceNeeded(left);
  *out = new char[size_needed];
  char* fragment = *out;

  bool begin = true;
  do {
    // determine next fragment part.
    size_t avail = _lba_size;
    avail = avail > kNofHeaderSize ? avail - kNofHeaderSize : 0;
    const size_t fragment_length = (left < avail) ? left : avail;

    NofRecordType type;
    const bool end = (left == fragment_length);
    if (begin && end) {
      type = NofRecordType::kFullType;
    } else if (begin) {
      type = NofRecordType::kFirstType;
    } else if (end) {
      type = NofRecordType::kLastType;
    } else {
      type = NofRecordType::kMiddleType;
    }
    size_t frag_begin_addr = walker;

    memset(fragment + frag_begin_addr, 0, _lba_size);  // Ensure no stale bits.
    memcpy(fragment + frag_begin_addr + kNofHeaderSize, ptr,
           fragment_length);  // new body.
    // Build header
    fragment[frag_begin_addr + 4] = static_cast<char>(fragment_length & 0xffu);
    fragment[frag_begin_addr + 5] =
        static_cast<char>((fragment_length >> 8) & 0xffu);
    fragment[frag_begin_addr + 6] =
        static_cast<char>((fragment_length >> 16) & 0xffu);
    fragment[frag_begin_addr + 7] = static_cast<char>(type);
    // CRC
    uint32_t crc = crc32c::Extend(_type_crc[static_cast<uint32_t>(type)], ptr,
                                  fragment_length);
    crc = crc32c::Mask(crc);
    EncodeFixed32(fragment + frag_begin_addr, crc);
    walker += fragment_length + kNofHeaderSize;
    ptr += fragment_length;
    left -= fragment_length;
    begin = false;
  } while (status.ok() && left > 0);
  return status;
}

Status NofCommitter::Commit(const Slice& data, uint64_t* lbas, bool add_flag) {
  Status status = Status::OK();
  const char* ptr = data.data();
  size_t walker = 0;
  size_t left = data.size();

  size_t size_needed = SpaceNeeded(left);

  if (!(status = FromStatus(_write_buffer.ReallocBuffer(size_needed))).ok()) {
    NOFDB_LOG_ERROR("Error: Commit: Failed resizing buffer\n");
    return status;
  }
  char* fragment;
  if (!(status = FromStatus(_write_buffer.GetBuffer((void**)&fragment))).ok()) {
    NOFDB_LOG_ERROR("Error: Commit: Failed getting buffer\n");
    return status;
  }

  bool begin = true;
  uint64_t lbas_iter = 0;
  if (lbas != nullptr) {
    *lbas = 0;
  }
  do {
    // determine next fragment part.
    size_t avail = _lba_size;
    avail = avail > kNofHeaderSize ? avail - kNofHeaderSize : 0;
    const size_t fragment_length = (left < avail) ? left : avail;

    NofRecordType type;
    const bool end = (left == fragment_length);
    if (begin && end) {
      type = NofRecordType::kFullType;
    } else if (begin) {
      type = NofRecordType::kFirstType;
    } else if (end) {
      type = NofRecordType::kLastType;
    } else {
      type = NofRecordType::kMiddleType;
    }
    size_t frag_begin_addr = 0;
    frag_begin_addr = walker;

    memset(fragment + frag_begin_addr, 0, _lba_size);  // Ensure no stale bits.
    memcpy(fragment + frag_begin_addr + kNofHeaderSize, ptr,
           fragment_length);  // new body.
    // Build header
    fragment[frag_begin_addr + 4] = static_cast<char>(fragment_length & 0xffu);
    fragment[frag_begin_addr + 5] =
        static_cast<char>((fragment_length >> 8) & 0xffu);
    fragment[frag_begin_addr + 6] =
        static_cast<char>((fragment_length >> 16) & 0xffu);
    fragment[frag_begin_addr + 7] = static_cast<char>(type);
    // CRC
    uint32_t crc = crc32c::Extend(_type_crc[static_cast<uint32_t>(type)], ptr,
                                  fragment_length);
    crc = crc32c::Mask(crc);
    EncodeFixed32(fragment + frag_begin_addr, crc);
    walker += fragment_length + kNofHeaderSize;
    ptr += fragment_length;
    left -= fragment_length;
    begin = false;
  } while (status.ok() && left > 0);

  status = FromStatus(_log->Append(_write_buffer, 0, size_needed, &lbas_iter, false, add_flag));
  if (lbas != nullptr) {
    *lbas += lbas_iter;
  }
  if (!status.ok()) {
    NOFDB_LOG_ERROR("Error: Commit: Fatal append error\n");
  }

  if (!_keep_buffer) {
    status = FromStatus(_write_buffer.FreeBuffer());
    if (!status.ok()) {
      NOFDB_LOG_ERROR("Error: Commit: Failed freeing buffer\n");
    }
  }
  return status;
}

Status NofCommitter::SafeCommit(const Slice& data, uint64_t* lbas, bool add_flag) {
  if (!SpaceEnough(data)) {
    NOFDB_LOG_ERROR("ERROR: Committer: No space left for Committer\n");
    return Status::IOError("No space left");
  }
  return Commit(data, lbas, add_flag);
}

Status NofCommitter::GetCommitReader(uint8_t reader_number, uint64_t begin,
                                       uint64_t end,
                                       NofCommitReader* reader) {
  if (begin >= end || reader_number >= _number_of_readers) {
    return Status::InvalidArgument();
  }
  reader->commit_start = begin;
  reader->commit_end = end;
  reader->commit_ptr = reader->commit_start;
  reader->reader_nr = reader_number;
  reader->scratch = NoFDBConfig::deadbeef;
  if (!FromStatus(_read_buffer[reader->reader_nr]->ReallocBuffer(_lba_size)).ok()) {
    NOFDB_LOG_ERROR("Error: Commit: Buffer memory limit\n");
    return Status::MemoryLimit();
  }

  return Status::OK();
}

bool NofCommitter::SeekCommitReader(NofCommitReader& reader,
                                      Slice* record) {
  // buffering issue
  if (_read_buffer[reader.reader_nr]->GetBufferSize() == 0) {
    NOFDB_LOG_ERROR("ERROR: Commit: try to seek an undefined commit\n");
    return false;
  }
  if (reader.commit_ptr >= reader.commit_end) {
    return false;
  }
  reader.scratch.clear();
  record->clear();
  bool in_fragmented_record = false;

  while (reader.commit_ptr < reader.commit_end &&
         reader.commit_ptr >= reader.commit_start) {
    const size_t to_read =
        (reader.commit_end - reader.commit_ptr) * _lba_size > _lba_size
            ? _lba_size
            : (reader.commit_end - reader.commit_ptr) * _lba_size; //此处代码可能有问题，暂时不管
    // first read header (prevents reading too much)
    _log->Read(reader.commit_ptr, *(&_read_buffer[reader.reader_nr]), 0,
               _lba_size, true);
    // parse header
    const char* header;
    _read_buffer[reader.reader_nr]->GetBuffer((void**)&header);
    const uint32_t a = static_cast<uint32_t>(header[4]) & 0xff;
    const uint32_t b = static_cast<uint32_t>(header[5]) & 0xff;
    const uint32_t c = static_cast<uint32_t>(header[6]) & 0xff;
    const uint32_t d = static_cast<uint32_t>(header[7]);
    NofRecordType type = d > kNofRecordTypeLast
                               ? NofRecordType::kInvalid
                               : static_cast<NofRecordType>(d);
    const uint32_t length = a | (b << 8) | (c << 16);
    // read potential body
    if (length > _lba_size && length <= to_read - kNofHeaderSize) {
      _read_buffer[reader.reader_nr]->ReallocBuffer(to_read);
      _read_buffer[reader.reader_nr]->GetBuffer((void**)&header);
      // TODO: Could also skip first block, but atm addr is bugged.
      _log->Read(reader.commit_ptr, *(&_read_buffer[reader.reader_nr]), 0,
                 to_read, true);
    }
    // TODO: we need better error handling at some point than setting to wrong
    // tag.
    if (kNofHeaderSize + length > to_read) {
      type = NofRecordType::kInvalid;
    }
    // Validate CRC
    {
      uint32_t expected_crc = crc32c::Unmask(DecodeFixed32(header));
      uint32_t actual_crc = crc32c::Value(header + kNofHeaderSize - 1, length + 1);
      if (actual_crc != expected_crc) {
        NOFDB_LOG_ERROR("ERROR: Seek commit: Corrupt crc length: %u type: %u reader.commit_ptr: %lu reader.commit_end: %lu expected_crc: %u actual_crc: %u\n",
                        length, d, reader.commit_ptr, reader.commit_end, expected_crc, actual_crc);
        type = NofRecordType::kInvalid;
      }
    }
    reader.commit_ptr += (length + _lba_size - 1) / _lba_size;
    switch (type) {
      case NofRecordType::kFullType:
        reader.scratch.assign(header + kNofHeaderSize, length);
        *record = Slice(reader.scratch);
        return true;
      case NofRecordType::kFirstType:
        reader.scratch.assign(header + kNofHeaderSize, length);
        in_fragmented_record = true;
        break;
      case NofRecordType::kMiddleType:
        if (!in_fragmented_record) {
        } else {
          reader.scratch.append(header + kNofHeaderSize, length);
        }
        break;
      case NofRecordType::kLastType:
        if (!in_fragmented_record) {
        } else {
          reader.scratch.append(header + kNofHeaderSize, length);
          *record = Slice(reader.scratch);
          return true;
        }
        break;
      default:
        in_fragmented_record = false;
        reader.scratch.clear();
        return false;
        break;
    }
  }
  return false;
}

bool NofCommitter::CloseCommit(NofCommitReader& reader) {
  if (!_keep_buffer) {
    _read_buffer[reader.reader_nr]->FreeBuffer();
  }
  reader.scratch.clear();
  return true;
}

Status NofCommitter::GetCommitReaderString(std::string* in,
                                             NofCommitReaderString* reader) {
  reader->commit_start = 0;
  reader->commit_end = in->size();
  reader->commit_ptr = reader->commit_start;
  reader->in = in;
  reader->scratch = NoFDBConfig::deadbeef;
  return Status::OK();
}

bool NofCommitter::SeekCommitReaderString(NofCommitReaderString& reader,
                                            Slice* record) {
  if (reader.commit_ptr >= reader.commit_end) {
    return false;
  }
  reader.scratch.clear();
  record->clear();
  bool in_fragmented_record = false;

  while (reader.commit_ptr < reader.commit_end &&
         reader.commit_ptr >= reader.commit_start) {
    const size_t to_read = (reader.commit_end - reader.commit_ptr) > _lba_size
                               ? _lba_size
                               : (reader.commit_end - reader.commit_ptr);
    // parse header
    const char* header = reader.in->data() + reader.commit_ptr;
    const uint32_t a = static_cast<uint32_t>(header[4]) & 0xff;
    const uint32_t b = static_cast<uint32_t>(header[5]) & 0xff;
    const uint32_t c = static_cast<uint32_t>(header[6]) & 0xff;
    const uint32_t d = static_cast<uint32_t>(header[7]);
    NofRecordType type = d > kNofRecordTypeLast
                               ? NofRecordType::kInvalid
                               : static_cast<NofRecordType>(d);
    const uint32_t length = a | (b << 8) | (c << 16);
    // TODO: we need better error handling at some point than setting to wrong
    // tag.
    if (kNofHeaderSize + length > to_read) {
      type = NofRecordType::kInvalid;
    }
    // Validate CRC
    {
      uint32_t expected_crc = crc32c::Unmask(DecodeFixed32(header));
      uint32_t actual_crc = crc32c::Value(header + kNofHeaderSize - 1, length + 1);
      if (actual_crc != expected_crc) {
        NOFDB_LOG_ERROR("ERROR: Seek commit: Corrupt crc length: %u type: %u reader.commit_ptr: %lu reader.commit_end: %lu expected_crc: %u actual_crc: %u\n",
                        length, d, reader.commit_ptr, reader.commit_end, expected_crc, actual_crc);
        type = NofRecordType::kInvalid;
      }
    }
    reader.commit_ptr +=
        ((length + kNofHeaderSize + _lba_size - 1) / _lba_size) * _lba_size;
    switch (type) {
      case NofRecordType::kFullType:
        reader.scratch.assign(header + kNofHeaderSize, length);
        *record = Slice(reader.scratch);
        return true;
      case NofRecordType::kFirstType:
        reader.scratch.assign(header + kNofHeaderSize, length);
        in_fragmented_record = true;
        break;
      case NofRecordType::kMiddleType:
        if (!in_fragmented_record) {
        } else {
          reader.scratch.append(header + kNofHeaderSize, length);
        }
        break;
      case NofRecordType::kLastType:
        if (!in_fragmented_record) {
        } else {
          reader.scratch.append(header + kNofHeaderSize, length);
          *record = Slice(reader.scratch);
          return true;
        }
        break;
      default:
        in_fragmented_record = false;
        reader.scratch.clear();
        return false;
        break;
    }
  }
  return false;
}

bool NofCommitter::WALSeekCommitReaderString(NofCommitReaderString& reader,
                                       Slice* record, uint32_t& version, uint64_t wal_buffer_size, bool* is_recovery) {
  if (reader.commit_ptr >= reader.commit_end) {
    return false;
  }
  reader.scratch.clear();
  record->clear();

  if(reader.commit_ptr < reader.commit_end && reader.commit_ptr >= reader.commit_start) {
    char* header = (char*)reader.in->data() + reader.commit_ptr;
    uint16_t async_flag = DecodeFixed16(header);
    if(async_flag != 0xff){
      return false;
    }
    uint32_t now_version = DecodeFixed32(header + 2);
    if(is_recovery){
      if(*is_recovery == true){
        NOFDB_LOG_INFO("WALSeekCommitReaderString: recovery wal_version from %lu to %lu\n", version, now_version);
        version = now_version;
        *is_recovery = false;
      }
    }
    if(now_version < version){
      return false;
    }
    uint32_t ture_crc = crc32c::Unmask(DecodeFixed32(header + 2 + 4));
    const size_t to_read = DecodeFixed64(header + 2 + 4 + 4);

    uint32_t actual_crc = crc32c::Value(header + KHeaderWAL, to_read);
    if (actual_crc != ture_crc) {
      NOFDB_LOG_ERROR("ERROR: Seek commit: Corrupt crc length: %lu reader.commit_ptr: %lu reader.commit_end: %lu ture_crc: %u actual_crc %u\n",
                      to_read, reader.commit_ptr, reader.commit_end, ture_crc, actual_crc);
      return false;
    }

    reader.commit_ptr += ((to_read + KHeaderWAL + wal_buffer_size - 1) / wal_buffer_size) * wal_buffer_size;
    reader.scratch.assign(header + KHeaderWAL, to_read);
    *record = Slice(reader.scratch);
  }
  return true;
}

bool NofCommitter::CloseCommitString(NofCommitReaderString& reader) {
  reader.scratch.clear();
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
