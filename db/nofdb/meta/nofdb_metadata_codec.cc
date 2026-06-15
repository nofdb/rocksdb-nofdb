#include "db/nofdb/meta/nofdb_metadata_codec.h"

#include <cstring>
#include <limits>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_metadata {

namespace {

constexpr uint64_t kCheckpointHeaderPrefixBytes =
    kCheckpointHeaderSize - sizeof(uint32_t);
constexpr uint64_t kDeltaHeaderPrefixBytes =
    kDeltaHeaderSize - sizeof(uint32_t);

bool FitsUint32(uint64_t value) {
  return value <= std::numeric_limits<uint32_t>::max();
}

uint32_t ComputeRecordCRC(const char* data, uint64_t header_prefix_len,
                          uint64_t body_offset, uint64_t body_len) {
  uint32_t crc = crc32c::Value(data, header_prefix_len);
  if (body_len != 0) {
    crc = crc32c::Extend(crc, data + body_offset, body_len);
  }
  return crc32c::Mask(crc);
}

Status RequireCapacity(uint64_t required, uint64_t capacity,
                       const char* context) {
  if (required > capacity) {
    return Status::InvalidArgument(context, "buffer too small");
  }
  return Status::OK();
}

Status EncodeLengthPrefixedSliceToBuffer(const Slice& value, char** cursor,
                                         char* limit) {
  if (!FitsUint32(value.size())) {
    return Status::InvalidArgument("NoFDB metadata slice exceeds uint32");
  }
  const uint64_t encoded_len = LengthPrefixedSliceSize(value);
  if (static_cast<uint64_t>(limit - *cursor) < encoded_len) {
    return Status::InvalidArgument("NoFDB metadata length-prefixed slice "
                                   "buffer too small");
  }
  *cursor = EncodeVarint32(*cursor, static_cast<uint32_t>(value.size()));
  if (value.size() != 0) {
    std::memcpy(*cursor, value.data(), value.size());
    *cursor += value.size();
  }
  return Status::OK();
}

Status DecodeLengthPrefixedSliceFromInput(Slice* input, Slice* value) {
  if (!GetLengthPrefixedSlice(input, value)) {
    return Status::Corruption("NoFDB metadata length-prefixed slice");
  }
  return Status::OK();
}

}  // namespace

bool IsKnownMetadataSectionType(uint16_t type) {
  switch (static_cast<NoFDBMetadataSectionType>(type)) {
    case NoFDBMetadataSectionType::kVersionState:
    case NoFDBMetadataSectionType::kSSTableMetadata:
    case NoFDBMetadataSectionType::kAllocatorState:
    case NoFDBMetadataSectionType::kAllocatorDelta:
    case NoFDBMetadataSectionType::kCompactionState:
    case NoFDBMetadataSectionType::kOwnerWALState:
      return true;
    default:
      return false;
  }
}

bool IsKnownSSTablePersistentState(uint8_t state) {
  switch (static_cast<NoFDBSSTablePersistentState>(state)) {
    case NoFDBSSTablePersistentState::kLive:
    case NoFDBSSTablePersistentState::kDeleted:
    case NoFDBSSTablePersistentState::kPendingReclaim:
    case NoFDBSSTablePersistentState::kFree:
      return true;
    default:
      return false;
  }
}

bool IsKnownAllocatorDeltaOpType(uint8_t op_type) {
  switch (static_cast<NoFDBAllocatorDeltaOpType>(op_type)) {
    case NoFDBAllocatorDeltaOpType::kAlloc:
    case NoFDBAllocatorDeltaOpType::kFree:
    case NoFDBAllocatorDeltaOpType::kReserve:
      return true;
    default:
      return false;
  }
}

uint64_t AlignMetadataSize(uint64_t size, uint64_t block_size) {
  if (block_size == 0) {
    return 0;
  }
  return ((size + block_size - 1) / block_size) * block_size;
}

uint64_t LengthPrefixedSliceSize(const Slice& value) {
  return static_cast<uint64_t>(VarintLength(value.size())) + value.size();
}

uint64_t SSTableMetadataEntrySize(
    const NoFDBSSTableMetadataEntryView& entry) {
  return 8 + 1 + 1 + 1 + 8 + 8 + 8 + 8 +
         LengthPrefixedSliceSize(entry.smallest) +
         LengthPrefixedSliceSize(entry.largest);
}

Status EncodeCheckpointRecord(
    const NoFDBMetadataCheckpointHeader& header, const Slice& body,
    uint64_t block_size, char* out, uint64_t capacity,
    uint64_t* logical_len, uint64_t* aligned_len) {
  if (out == nullptr || logical_len == nullptr || aligned_len == nullptr) {
    return Status::InvalidArgument("NoFDB checkpoint encode null argument");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("NoFDB checkpoint block size is zero");
  }
  if (body.size() > std::numeric_limits<uint64_t>::max() -
                        kCheckpointHeaderSize) {
    return Status::InvalidArgument("NoFDB checkpoint size overflow");
  }
  *logical_len = kCheckpointHeaderSize + body.size();
  *aligned_len = AlignMetadataSize(*logical_len, block_size);
  Status s = RequireCapacity(*aligned_len, capacity,
                             "NoFDB checkpoint encode");
  if (!s.ok()) {
    return s;
  }

  EncodeFixed32(out, kCheckpointRecordMagic);
  EncodeFixed64(out + 4, header.metadata_epoch);
  EncodeFixed64(out + 12, header.last_sequence);
  EncodeFixed64(out + 20, header.next_sstable_id);
  EncodeFixed32(out + 28, header.section_count);
  EncodeFixed64(out + 32, body.size());
  EncodeFixed32(out + 40, 0);
  if (body.size() != 0) {
    std::memcpy(out + kCheckpointHeaderSize, body.data(), body.size());
  }
  if (*aligned_len > *logical_len) {
    std::memset(out + *logical_len, 0, *aligned_len - *logical_len);
  }
  EncodeFixed32(out + 40,
                ComputeRecordCRC(out, kCheckpointHeaderPrefixBytes,
                                 kCheckpointHeaderSize, body.size()));
  return Status::OK();
}

Status DecodeCheckpointHeader(const char* data, uint64_t available_bytes,
                              uint64_t block_size,
                              NoFDBMetadataCheckpointHeader* header) {
  if (data == nullptr || header == nullptr) {
    return Status::InvalidArgument("NoFDB checkpoint decode null argument");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("NoFDB checkpoint block size is zero");
  }
  if (available_bytes < kCheckpointHeaderSize) {
    return Status::Corruption("NoFDB checkpoint header truncated");
  }
  NoFDBMetadataCheckpointHeader decoded;
  decoded.checkpoint_magic = DecodeFixed32(data);
  decoded.metadata_epoch = DecodeFixed64(data + 4);
  decoded.last_sequence = DecodeFixed64(data + 12);
  decoded.next_sstable_id = DecodeFixed64(data + 20);
  decoded.section_count = DecodeFixed32(data + 28);
  decoded.body_length = DecodeFixed64(data + 32);
  decoded.crc = DecodeFixed32(data + 40);

  if (decoded.checkpoint_magic != kCheckpointRecordMagic) {
    return Status::Corruption("NoFDB checkpoint magic mismatch");
  }
  if (decoded.body_length > std::numeric_limits<uint64_t>::max() -
                                kCheckpointHeaderSize) {
    return Status::Corruption("NoFDB checkpoint length overflow");
  }
  const uint64_t logical_len = kCheckpointHeaderSize + decoded.body_length;
  const uint64_t aligned_len = AlignMetadataSize(logical_len, block_size);
  if (logical_len > aligned_len || aligned_len > available_bytes) {
    return Status::Corruption("NoFDB checkpoint length invalid");
  }
  if (ComputeRecordCRC(data, kCheckpointHeaderPrefixBytes,
                       kCheckpointHeaderSize, decoded.body_length) !=
      decoded.crc) {
    return Status::Corruption("NoFDB checkpoint crc mismatch");
  }
  *header = decoded;
  return Status::OK();
}

Status EncodeDeltaRecord(const NoFDBMetadataDeltaHeader& header,
                         const Slice& body, uint64_t block_size, char* out,
                         uint64_t capacity, uint64_t* logical_len,
                         uint64_t* aligned_len) {
  if (out == nullptr || logical_len == nullptr || aligned_len == nullptr) {
    return Status::InvalidArgument("NoFDB delta encode null argument");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("NoFDB delta block size is zero");
  }
  if (header.metadata_epoch <= header.previous_epoch) {
    return Status::InvalidArgument("NoFDB delta epoch is not advancing");
  }
  if (body.size() > std::numeric_limits<uint64_t>::max() -
                        kDeltaHeaderSize) {
    return Status::InvalidArgument("NoFDB delta size overflow");
  }
  *logical_len = kDeltaHeaderSize + body.size();
  *aligned_len = AlignMetadataSize(*logical_len, block_size);
  Status s = RequireCapacity(*aligned_len, capacity, "NoFDB delta encode");
  if (!s.ok()) {
    return s;
  }

  EncodeFixed32(out, kDeltaRecordMagic);
  EncodeFixed64(out + 4, header.previous_epoch);
  EncodeFixed64(out + 12, header.metadata_epoch);
  EncodeFixed32(out + 20, header.section_count);
  EncodeFixed64(out + 24, body.size());
  EncodeFixed32(out + 32, 0);
  if (body.size() != 0) {
    std::memcpy(out + kDeltaHeaderSize, body.data(), body.size());
  }
  if (*aligned_len > *logical_len) {
    std::memset(out + *logical_len, 0, *aligned_len - *logical_len);
  }
  EncodeFixed32(out + 32,
                ComputeRecordCRC(out, kDeltaHeaderPrefixBytes,
                                 kDeltaHeaderSize, body.size()));
  return Status::OK();
}

Status DecodeDeltaHeader(const char* data, uint64_t available_bytes,
                         uint64_t block_size,
                         NoFDBMetadataDeltaHeader* header) {
  if (data == nullptr || header == nullptr) {
    return Status::InvalidArgument("NoFDB delta decode null argument");
  }
  if (block_size == 0) {
    return Status::InvalidArgument("NoFDB delta block size is zero");
  }
  if (available_bytes < kDeltaHeaderSize) {
    return Status::Corruption("NoFDB delta header truncated");
  }
  NoFDBMetadataDeltaHeader decoded;
  decoded.delta_magic = DecodeFixed32(data);
  decoded.previous_epoch = DecodeFixed64(data + 4);
  decoded.metadata_epoch = DecodeFixed64(data + 12);
  decoded.section_count = DecodeFixed32(data + 20);
  decoded.body_length = DecodeFixed64(data + 24);
  decoded.crc = DecodeFixed32(data + 32);

  if (decoded.delta_magic != kDeltaRecordMagic) {
    return Status::Corruption("NoFDB delta magic mismatch");
  }
  if (decoded.metadata_epoch <= decoded.previous_epoch) {
    return Status::Corruption("NoFDB delta epoch is not advancing");
  }
  if (decoded.body_length > std::numeric_limits<uint64_t>::max() -
                             kDeltaHeaderSize) {
    return Status::Corruption("NoFDB delta length overflow");
  }
  const uint64_t logical_len = kDeltaHeaderSize + decoded.body_length;
  const uint64_t aligned_len = AlignMetadataSize(logical_len, block_size);
  if (logical_len > aligned_len || aligned_len > available_bytes) {
    return Status::Corruption("NoFDB delta length invalid");
  }
  if (ComputeRecordCRC(data, kDeltaHeaderPrefixBytes, kDeltaHeaderSize,
                       decoded.body_length) != decoded.crc) {
    return Status::Corruption("NoFDB delta crc mismatch");
  }
  *header = decoded;
  return Status::OK();
}

Status EncodeSectionHeader(const NoFDBMetadataSectionHeader& header,
                           char* out, uint64_t capacity,
                           uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB section encode null argument");
  }
  Status s = RequireCapacity(kSectionHeaderSize, capacity,
                             "NoFDB section encode");
  if (!s.ok()) {
    return s;
  }
  const uint16_t section_type = static_cast<uint16_t>(header.section_type);
  if (!IsKnownMetadataSectionType(section_type)) {
    return Status::InvalidArgument("NoFDB unknown metadata section type");
  }
  EncodeFixed16(out, section_type);
  EncodeFixed64(out + 2, header.section_length);
  *encoded_len = kSectionHeaderSize;
  return Status::OK();
}

Status DecodeSectionHeader(const Slice& input, uint64_t* offset,
                           NoFDBMetadataSectionHeader* header) {
  if (offset == nullptr || header == nullptr) {
    return Status::InvalidArgument("NoFDB section decode null argument");
  }
  if (*offset > input.size() ||
      input.size() - *offset < kSectionHeaderSize) {
    return Status::Corruption("NoFDB section header truncated");
  }
  const char* data = input.data() + *offset;
  const uint16_t section_type = DecodeFixed16(data);
  if (!IsKnownMetadataSectionType(section_type)) {
    return Status::Corruption("NoFDB unknown metadata section type");
  }
  header->section_type =
      static_cast<NoFDBMetadataSectionType>(section_type);
  header->section_length = DecodeFixed64(data + 2);
  *offset += kSectionHeaderSize;
  return Status::OK();
}

Status EncodeSSTableMetadataEntry(
    const NoFDBSSTableMetadataEntryView& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB SST metadata encode null argument");
  }
  if (!IsKnownSSTablePersistentState(static_cast<uint8_t>(entry.state))) {
    return Status::InvalidArgument("NoFDB SST metadata state invalid");
  }
  const uint64_t entry_size = SSTableMetadataEntrySize(entry);
  Status s = RequireCapacity(entry_size, capacity,
                             "NoFDB SST metadata encode");
  if (!s.ok()) {
    return s;
  }
  char* cursor = out;
  char* limit = out + capacity;
  EncodeFixed64(cursor, entry.sstable_id);
  cursor += 8;
  cursor[0] = static_cast<char>(static_cast<uint8_t>(entry.state));
  cursor[1] = static_cast<char>(entry.level);
  cursor[2] = static_cast<char>(entry.l0_stream);
  cursor += 3;
  EncodeFixed64(cursor, entry.l0_epoch);
  cursor += 8;
  EncodeFixed64(cursor, entry.lba_start);
  cursor += 8;
  EncodeFixed64(cursor, entry.lba_blocks);
  cursor += 8;
  EncodeFixed64(cursor, entry.used_blocks);
  cursor += 8;
  s = EncodeLengthPrefixedSliceToBuffer(entry.smallest, &cursor, limit);
  if (!s.ok()) {
    return s;
  }
  s = EncodeLengthPrefixedSliceToBuffer(entry.largest, &cursor, limit);
  if (!s.ok()) {
    return s;
  }
  *encoded_len = static_cast<uint64_t>(cursor - out);
  return Status::OK();
}

Status DecodeSSTableMetadataEntry(const Slice& input, uint64_t* offset,
                                  NoFDBSSTableMetadataEntryView* entry) {
  if (offset == nullptr || entry == nullptr) {
    return Status::InvalidArgument("NoFDB SST metadata decode null argument");
  }
  constexpr uint64_t fixed_size = 8 + 1 + 1 + 1 + 8 + 8 + 8 + 8;
  if (*offset > input.size() || input.size() - *offset < fixed_size) {
    return Status::Corruption("NoFDB SST metadata entry truncated");
  }
  Slice cursor(input.data() + *offset, input.size() - *offset);
  const char* data = cursor.data();
  entry->sstable_id = DecodeFixed64(data);
  data += 8;
  const uint8_t state = DecodeFixed8(data);
  if (!IsKnownSSTablePersistentState(state)) {
    return Status::Corruption("NoFDB SST metadata state invalid");
  }
  entry->state = static_cast<NoFDBSSTablePersistentState>(state);
  entry->level = DecodeFixed8(data + 1);
  entry->l0_stream = DecodeFixed8(data + 2);
  data += 3;
  entry->l0_epoch = DecodeFixed64(data);
  data += 8;
  entry->lba_start = DecodeFixed64(data);
  data += 8;
  entry->lba_blocks = DecodeFixed64(data);
  data += 8;
  entry->used_blocks = DecodeFixed64(data);
  data += 8;
  cursor.remove_prefix(fixed_size);
  Status s = DecodeLengthPrefixedSliceFromInput(&cursor, &entry->smallest);
  if (!s.ok()) {
    return s;
  }
  s = DecodeLengthPrefixedSliceFromInput(&cursor, &entry->largest);
  if (!s.ok()) {
    return s;
  }
  *offset = input.size() - cursor.size();
  return Status::OK();
}

Status EncodeAllocatorStateHeader(const NoFDBAllocatorStateHeader& header,
                                  char* out, uint64_t capacity,
                                  uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB allocator header encode null");
  }
  Status s = RequireCapacity(kAllocatorStateHeaderSize, capacity,
                             "NoFDB allocator header encode");
  if (!s.ok()) {
    return s;
  }
  EncodeFixed64(out, header.slot_count);
  EncodeFixed64(out + 8, header.slot_bitmap_bytes);
  *encoded_len = kAllocatorStateHeaderSize;
  return Status::OK();
}

Status DecodeAllocatorStateHeader(const Slice& input, uint64_t* offset,
                                  NoFDBAllocatorStateHeader* header) {
  if (offset == nullptr || header == nullptr) {
    return Status::InvalidArgument("NoFDB allocator header decode null");
  }
  if (*offset > input.size() ||
      input.size() - *offset < kAllocatorStateHeaderSize) {
    return Status::Corruption("NoFDB allocator header truncated");
  }
  const char* data = input.data() + *offset;
  header->slot_count = DecodeFixed64(data);
  header->slot_bitmap_bytes = DecodeFixed64(data + 8);
  *offset += kAllocatorStateHeaderSize;
  return Status::OK();
}

Status EncodeAllocatorDeltaOp(const NoFDBAllocatorDeltaOp& op, char* out,
                              uint64_t capacity, uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB allocator delta encode null");
  }
  if (!IsKnownAllocatorDeltaOpType(static_cast<uint8_t>(op.op_type))) {
    return Status::InvalidArgument("NoFDB allocator delta op invalid");
  }
  Status s = RequireCapacity(kAllocatorDeltaOpSize, capacity,
                             "NoFDB allocator delta encode");
  if (!s.ok()) {
    return s;
  }
  out[0] = static_cast<char>(static_cast<uint8_t>(op.op_type));
  EncodeFixed64(out + 1, op.slot_start);
  EncodeFixed64(out + 9, op.slot_count);
  *encoded_len = kAllocatorDeltaOpSize;
  return Status::OK();
}

Status DecodeAllocatorDeltaOp(const Slice& input, uint64_t* offset,
                              NoFDBAllocatorDeltaOp* op) {
  if (offset == nullptr || op == nullptr) {
    return Status::InvalidArgument("NoFDB allocator delta decode null");
  }
  if (*offset > input.size() ||
      input.size() - *offset < kAllocatorDeltaOpSize) {
    return Status::Corruption("NoFDB allocator delta truncated");
  }
  const char* data = input.data() + *offset;
  const uint8_t op_type = DecodeFixed8(data);
  if (!IsKnownAllocatorDeltaOpType(op_type)) {
    return Status::Corruption("NoFDB allocator delta op invalid");
  }
  op->op_type = static_cast<NoFDBAllocatorDeltaOpType>(op_type);
  op->slot_start = DecodeFixed64(data + 1);
  op->slot_count = DecodeFixed64(data + 9);
  *offset += kAllocatorDeltaOpSize;
  return Status::OK();
}

Status EncodeOwnerWALStateFixedEntry(
    const NoFDBOwnerWALStateFixedEntry& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL state encode null");
  }
  Status s = RequireCapacity(kOwnerWALStateFixedSize, capacity,
                             "NoFDB owner WAL state encode");
  if (!s.ok()) {
    return s;
  }
  EncodeFixed32(out, entry.owner_id);
  EncodeFixed32(out + 4, entry.active_segment_id);
  EncodeFixed64(out + 8, entry.active_generation);
  EncodeFixed64(out + 16, entry.append_lba_offset);
  EncodeFixed64(out + 24, entry.next_record_index);
  EncodeFixed32(out + 32, entry.replay_start_segment_id);
  EncodeFixed64(out + 36, entry.replay_start_generation);
  EncodeFixed32(out + 44, entry.reclaim_segment_id);
  EncodeFixed64(out + 48, entry.reclaim_generation);
  EncodeFixed32(out + 56, entry.sealed_epoch_count);
  *encoded_len = kOwnerWALStateFixedSize;
  return Status::OK();
}

Status DecodeOwnerWALStateFixedEntry(const Slice& input, uint64_t* offset,
                                     NoFDBOwnerWALStateFixedEntry* entry) {
  if (offset == nullptr || entry == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL state decode null");
  }
  if (*offset > input.size() ||
      input.size() - *offset < kOwnerWALStateFixedSize) {
    return Status::Corruption("NoFDB owner WAL state truncated");
  }
  const char* data = input.data() + *offset;
  entry->owner_id = DecodeFixed32(data);
  entry->active_segment_id = DecodeFixed32(data + 4);
  entry->active_generation = DecodeFixed64(data + 8);
  entry->append_lba_offset = DecodeFixed64(data + 16);
  entry->next_record_index = DecodeFixed64(data + 24);
  entry->replay_start_segment_id = DecodeFixed32(data + 32);
  entry->replay_start_generation = DecodeFixed64(data + 36);
  entry->reclaim_segment_id = DecodeFixed32(data + 44);
  entry->reclaim_generation = DecodeFixed64(data + 48);
  entry->sealed_epoch_count = DecodeFixed32(data + 56);
  *offset += kOwnerWALStateFixedSize;
  return Status::OK();
}

Status EncodeOwnerWALEpochStateEntry(
    const NoFDBOwnerWALEpochStateEntry& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len) {
  if (out == nullptr || encoded_len == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL epoch encode null");
  }
  Status s = RequireCapacity(kOwnerWALEpochStateSize, capacity,
                             "NoFDB owner WAL epoch encode");
  if (!s.ok()) {
    return s;
  }
  EncodeFixed64(out, entry.memtable_epoch);
  EncodeFixed64(out + 8, entry.wal_generation);
  EncodeFixed64(out + 16, entry.first_record_index);
  EncodeFixed64(out + 24, entry.last_record_index);
  EncodeFixed64(out + 32, entry.start_lba_offset);
  EncodeFixed64(out + 40, entry.end_lba_offset);
  *encoded_len = kOwnerWALEpochStateSize;
  return Status::OK();
}

Status DecodeOwnerWALEpochStateEntry(const Slice& input, uint64_t* offset,
                                     NoFDBOwnerWALEpochStateEntry* entry) {
  if (offset == nullptr || entry == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL epoch decode null");
  }
  if (*offset > input.size() ||
      input.size() - *offset < kOwnerWALEpochStateSize) {
    return Status::Corruption("NoFDB owner WAL epoch truncated");
  }
  const char* data = input.data() + *offset;
  entry->memtable_epoch = DecodeFixed64(data);
  entry->wal_generation = DecodeFixed64(data + 8);
  entry->first_record_index = DecodeFixed64(data + 16);
  entry->last_record_index = DecodeFixed64(data + 24);
  entry->start_lba_offset = DecodeFixed64(data + 32);
  entry->end_lba_offset = DecodeFixed64(data + 40);
  *offset += kOwnerWALEpochStateSize;
  return Status::OK();
}

}  // namespace nofdb_metadata
}  // namespace ROCKSDB_NAMESPACE

