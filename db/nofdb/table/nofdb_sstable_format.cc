#include "db/nofdb/table/nofdb_sstable_format.h"

#include "spdk/env.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint64_t kFooterMagicOffset = 0;
constexpr uint64_t kFooterVersionOffset = 8;
constexpr uint64_t kFooterTotalSizeOffset = 16;
constexpr uint64_t kFooterBodySizeOffset = 24;
constexpr uint64_t kFooterRestartCountOffset = 32;
constexpr uint64_t kFooterRestartArrayOffsetOffset = 40;
constexpr uint64_t kFooterKvCountOffset = 48;
constexpr uint64_t kFooterReservedOffset = 56;

}  // namespace

uint64_t NoFDBSSTableFormat::PaddedSize(uint64_t bytes, uint64_t alignment) {
  if (alignment == 0) {
    return bytes;
  }
  const uint64_t rem = bytes % alignment;
  if (rem == 0) {
    return bytes;
  }
  return bytes + alignment - rem;
}

Status NoFDBSSTableFormat::Decode(char* data, uint64_t bytes,
                                  NoFDBSSTableView* view,
                                  NoFDBSSTableBufferOwner owner) {
  if (view == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable view output is null");
  }
  *view = NoFDBSSTableView();
  view->data = data;
  view->total_size = bytes;
  view->owner = owner;

  if (data == nullptr) {
    return Status::Corruption("NoFDB SSTable data is null");
  }
  if (bytes < kFooterSize) {
    return Status::Corruption("NoFDB SSTable is smaller than footer");
  }

  const char* footer = data + bytes - kFooterSize;
  const uint64_t magic = DecodeFixed64(footer + kFooterMagicOffset);
  if (magic != kMagic) {
    return Status::Corruption("NoFDB SSTable footer magic mismatch");
  }

  const uint64_t version = DecodeFixed64(footer + kFooterVersionOffset);
  if (version !=
      static_cast<uint64_t>(NoFDBSSTableFormatVersion::kTailIndexV2)) {
    return Status::Corruption("NoFDB SSTable unsupported format version");
  }

  const uint64_t total_size = DecodeFixed64(footer + kFooterTotalSizeOffset);
  const uint64_t body_size = DecodeFixed64(footer + kFooterBodySizeOffset);
  const uint64_t restart_count =
      DecodeFixed64(footer + kFooterRestartCountOffset);
  const uint64_t restart_array_offset =
      DecodeFixed64(footer + kFooterRestartArrayOffsetOffset);
  const uint64_t kv_count = DecodeFixed64(footer + kFooterKvCountOffset);

  if (total_size != bytes) {
    return Status::Corruption("NoFDB SSTable total size mismatch");
  }
  if (body_size == 0 || restart_count == 0 || kv_count == 0) {
    return Status::Corruption("NoFDB SSTable has empty body or index");
  }
  if (restart_array_offset < body_size) {
    return Status::Corruption("NoFDB SSTable restart array overlaps body");
  }
  const uint64_t restart_bytes = restart_count * sizeof(uint64_t);
  if (restart_count > (bytes / sizeof(uint64_t)) ||
      restart_array_offset > bytes ||
      restart_bytes > bytes - restart_array_offset ||
      restart_array_offset + restart_bytes > bytes - kFooterSize) {
    return Status::Corruption("NoFDB SSTable restart array out of bounds");
  }

  view->data = data;
  view->total_size = total_size;
  view->body_offset = 0;
  view->body_size = body_size;
  view->restart_count = restart_count;
  view->restart_array_offset = restart_array_offset;
  view->kv_count = kv_count;
  view->version = NoFDBSSTableFormatVersion::kTailIndexV2;
  view->owner = owner;
  return Status::OK();
}

uint64_t NoFDBSSTableFormat::RestartPoint(const NoFDBSSTableView& view,
                                          uint64_t index) {
  if (index >= view.restart_count || view.data == nullptr) {
    return view.body_size;
  }
  return DecodeFixed64(view.restart_array_data() + index * sizeof(uint64_t)) +
         view.body_offset;
}

Status NoFDBSSTableFormat::EncodeFooter(char* data, uint64_t total_size,
                                        uint64_t body_size,
                                        uint64_t restart_count,
                                        uint64_t restart_array_offset,
                                        uint64_t kv_count) {
  if (data == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable footer buffer is null");
  }
  if (total_size < kFooterSize || body_size == 0 || restart_count == 0 ||
      kv_count == 0) {
    return Status::InvalidArgument("NoFDB SSTable footer arguments invalid");
  }
  const uint64_t restart_bytes = restart_count * sizeof(uint64_t);
  if (restart_count > (total_size / sizeof(uint64_t)) ||
      restart_array_offset < body_size || restart_array_offset > total_size ||
      restart_bytes > total_size - restart_array_offset ||
      restart_array_offset + restart_bytes > total_size - kFooterSize) {
    return Status::InvalidArgument("NoFDB SSTable footer bounds invalid");
  }

  char* footer = data + total_size - kFooterSize;
  EncodeFixed64(footer + kFooterMagicOffset, kMagic);
  EncodeFixed64(footer + kFooterVersionOffset,
                static_cast<uint64_t>(
                    NoFDBSSTableFormatVersion::kTailIndexV2));
  EncodeFixed64(footer + kFooterTotalSizeOffset, total_size);
  EncodeFixed64(footer + kFooterBodySizeOffset, body_size);
  EncodeFixed64(footer + kFooterRestartCountOffset, restart_count);
  EncodeFixed64(footer + kFooterRestartArrayOffsetOffset,
                restart_array_offset);
  EncodeFixed64(footer + kFooterKvCountOffset, kv_count);
  EncodeFixed64(footer + kFooterReservedOffset, 0);
  return Status::OK();
}

void NoFDBSSTableFormat::ReleaseOwnedBuffer(NoFDBSSTableView* view) {
  if (view == nullptr || view->data == nullptr) {
    return;
  }
  if (view->owner == NoFDBSSTableBufferOwner::kDeleteArray) {
    delete[] view->data;
  } else if (view->owner == NoFDBSSTableBufferOwner::kSpdkDma) {
    spdk_dma_free(view->data);
  }
  view->data = nullptr;
  view->owner = NoFDBSSTableBufferOwner::kNone;
}

}  // namespace ROCKSDB_NAMESPACE
