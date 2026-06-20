#include "db/nofdb/wal/nofdb_wal_segment_control.h"

#include <cstring>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint64_t kCrcOffset = 56;

}  // namespace

bool NoFDBWALSegmentControlCodec::IsKnownState(uint32_t state) {
  return state == static_cast<uint32_t>(NoFDBWALSegmentState::kFree) ||
         state == static_cast<uint32_t>(NoFDBWALSegmentState::kActive) ||
         state == static_cast<uint32_t>(NoFDBWALSegmentState::kSealed);
}

Status NoFDBWALSegmentControlCodec::Encode(
    const NoFDBWALSegmentControl& control, char* out, uint64_t out_size) {
  if (out == nullptr || out_size < kControlBlockSize) {
    return Status::InvalidArgument("invalid NoFDB WAL control output");
  }
  if (!IsKnownState(control.state)) {
    return Status::InvalidArgument("unknown NoFDB WAL control state");
  }
  std::memset(out, 0, out_size);
  EncodeFixed64(out + 0, kMagic);
  EncodeFixed32(out + 8, control.state);
  EncodeFixed32(out + 12, 0);
  EncodeFixed64(out + 16, control.segment_id);
  EncodeFixed64(out + 24, control.generation);
  EncodeFixed64(out + 32, control.data_start_offset);
  EncodeFixed64(out + 40, control.durable_end_offset);
  EncodeFixed64(out + 48, control.next_record_index);
  const uint32_t crc = crc32c::Mask(crc32c::Value(out, kCrcOffset));
  EncodeFixed32(out + kCrcOffset, crc);
  return Status::OK();
}

Status NoFDBWALSegmentControlCodec::Decode(
    const char* data, uint64_t size, NoFDBWALSegmentControl* control) {
  if (data == nullptr || control == nullptr || size < kEncodedSize) {
    return Status::InvalidArgument("invalid NoFDB WAL control input");
  }
  NoFDBWALSegmentControl parsed;
  parsed.magic = DecodeFixed64(data + 0);
  parsed.state = DecodeFixed32(data + 8);
  parsed.reserved = DecodeFixed32(data + 12);
  parsed.segment_id = DecodeFixed64(data + 16);
  parsed.generation = DecodeFixed64(data + 24);
  parsed.data_start_offset = DecodeFixed64(data + 32);
  parsed.durable_end_offset = DecodeFixed64(data + 40);
  parsed.next_record_index = DecodeFixed64(data + 48);
  parsed.crc = DecodeFixed32(data + kCrcOffset);

  if (parsed.magic != kMagic) {
    return Status::Corruption("NoFDB WAL control magic mismatch");
  }
  if (!IsKnownState(parsed.state)) {
    return Status::Corruption("NoFDB WAL control state is invalid");
  }
  const uint32_t expected = crc32c::Mask(crc32c::Value(data, kCrcOffset));
  if (parsed.crc != expected) {
    return Status::Corruption("NoFDB WAL control crc mismatch");
  }
  *control = parsed;
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
