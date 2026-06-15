#include "db/nofdb/meta/nofdb_current_pointer.h"

#include <cstring>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_metadata {

namespace {

constexpr uint64_t kCurrentPointerCRCBytes =
    kCurrentPointerHeaderSize - sizeof(uint32_t);

uint32_t ComputeCurrentPointerCRC(const char* data) {
  return crc32c::Mask(crc32c::Value(data, kCurrentPointerCRCBytes));
}

Status ValidateSlotSize(uint64_t lba_size, uint64_t available_bytes) {
  if (lba_size < kCurrentPointerHeaderSize) {
    return Status::InvalidArgument("NoFDB current pointer LBA too small");
  }
  if (available_bytes < lba_size) {
    return Status::InvalidArgument("NoFDB current pointer buffer too small");
  }
  return Status::OK();
}

}  // namespace

Status EncodeCurrentPointerSlot(const NoFDBCurrentPointerRecord& record,
                                uint64_t lba_size, char* out,
                                uint64_t capacity) {
  if (out == nullptr) {
    return Status::InvalidArgument("NoFDB current pointer encode null buffer");
  }
  Status s = ValidateSlotSize(lba_size, capacity);
  if (!s.ok()) {
    return s;
  }
  if (record.checkpoint_lba_count == 0) {
    return Status::InvalidArgument("NoFDB current pointer checkpoint empty");
  }
  if ((record.delta_lba_count == 0 && record.delta_start_lba != 0) ||
      (record.delta_lba_count != 0 && record.delta_start_lba == 0)) {
    return Status::InvalidArgument("NoFDB current pointer delta range invalid");
  }
  if (record.metadata_epoch < record.checkpoint_epoch ||
      record.owner_state_epoch > record.metadata_epoch) {
    return Status::InvalidArgument("NoFDB current pointer epoch invalid");
  }

  EncodeFixed32(out, kCurrentPointerMagic);
  EncodeFixed64(out + 4, record.metadata_epoch);
  EncodeFixed64(out + 12, record.checkpoint_epoch);
  EncodeFixed64(out + 20, record.checkpoint_start_lba);
  EncodeFixed64(out + 28, record.checkpoint_lba_count);
  EncodeFixed64(out + 36, record.delta_start_lba);
  EncodeFixed64(out + 44, record.delta_lba_count);
  EncodeFixed64(out + 52, record.metadata_log_head_lba);
  EncodeFixed64(out + 60, record.metadata_log_tail_lba);
  EncodeFixed64(out + 68, record.owner_state_epoch);
  EncodeFixed32(out + 76, 0);
  if (lba_size > kCurrentPointerHeaderSize) {
    std::memset(out + kCurrentPointerHeaderSize, 0,
                lba_size - kCurrentPointerHeaderSize);
  }
  EncodeFixed32(out + 76, ComputeCurrentPointerCRC(out));
  return Status::OK();
}

Status DecodeCurrentPointerSlot(const char* data, uint64_t available_bytes,
                                uint64_t lba_size,
                                NoFDBCurrentPointerRecord* out) {
  if (data == nullptr || out == nullptr) {
    return Status::InvalidArgument("NoFDB current pointer decode null");
  }
  Status s = ValidateSlotSize(lba_size, available_bytes);
  if (!s.ok()) {
    return s;
  }
  NoFDBCurrentPointerRecord decoded;
  decoded.pointer_magic = DecodeFixed32(data);
  decoded.metadata_epoch = DecodeFixed64(data + 4);
  decoded.checkpoint_epoch = DecodeFixed64(data + 12);
  decoded.checkpoint_start_lba = DecodeFixed64(data + 20);
  decoded.checkpoint_lba_count = DecodeFixed64(data + 28);
  decoded.delta_start_lba = DecodeFixed64(data + 36);
  decoded.delta_lba_count = DecodeFixed64(data + 44);
  decoded.metadata_log_head_lba = DecodeFixed64(data + 52);
  decoded.metadata_log_tail_lba = DecodeFixed64(data + 60);
  decoded.owner_state_epoch = DecodeFixed64(data + 68);
  decoded.crc = DecodeFixed32(data + 76);

  if (decoded.pointer_magic != kCurrentPointerMagic) {
    return Status::Corruption("NoFDB current pointer magic mismatch");
  }
  if (decoded.checkpoint_lba_count == 0) {
    return Status::Corruption("NoFDB current pointer checkpoint empty");
  }
  if ((decoded.delta_lba_count == 0 && decoded.delta_start_lba != 0) ||
      (decoded.delta_lba_count != 0 && decoded.delta_start_lba == 0)) {
    return Status::Corruption("NoFDB current pointer delta range invalid");
  }
  if (decoded.metadata_epoch < decoded.checkpoint_epoch ||
      decoded.owner_state_epoch > decoded.metadata_epoch) {
    return Status::Corruption("NoFDB current pointer epoch invalid");
  }
  if (ComputeCurrentPointerCRC(data) != decoded.crc) {
    return Status::Corruption("NoFDB current pointer crc mismatch");
  }
  *out = decoded;
  return Status::OK();
}

int CompareCurrentPointerEpoch(const NoFDBCurrentPointerRecord& lhs,
                               const NoFDBCurrentPointerRecord& rhs) {
  if (lhs.metadata_epoch < rhs.metadata_epoch) {
    return -1;
  }
  if (lhs.metadata_epoch > rhs.metadata_epoch) {
    return 1;
  }
  return 0;
}

}  // namespace nofdb_metadata
}  // namespace ROCKSDB_NAMESPACE

