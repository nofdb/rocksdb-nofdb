#include "db/nofdb/table/nofdb_sstable_footer.h"

#include "port/port.h"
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

}  // namespace

Status NoFDBSSTableFooterCodec::DecodeFromTailBlock(
    const char* tail_block, uint64_t tail_block_size,
    uint64_t table_aligned_size, NoFDBSSTableFooter* footer) {
  if (footer == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable footer output is null");
  }
  *footer = NoFDBSSTableFooter();
  if (tail_block == nullptr) {
    return Status::Corruption("NoFDB SSTable tail block is null");
  }
  if (tail_block_size < NoFDBSSTableFormat::kFooterSize) {
    return Status::Corruption("NoFDB SSTable tail block is too small");
  }
  if (table_aligned_size < NoFDBSSTableFormat::kFooterSize) {
    return Status::Corruption("NoFDB SSTable aligned size is too small");
  }

  const char* raw_footer =
      tail_block + tail_block_size - NoFDBSSTableFormat::kFooterSize;
  const uint64_t magic = DecodeFixed64(raw_footer + kFooterMagicOffset);
  if (magic != NoFDBSSTableFormat::kMagic) {
    return Status::Corruption("NoFDB SSTable footer magic mismatch");
  }

  const uint64_t version = DecodeFixed64(raw_footer + kFooterVersionOffset);
  if (version !=
      static_cast<uint64_t>(NoFDBSSTableFormatVersion::kTailIndexV2)) {
    return Status::Corruption("NoFDB SSTable unsupported format version");
  }

  footer->version = NoFDBSSTableFormatVersion::kTailIndexV2;
  footer->total_size = DecodeFixed64(raw_footer + kFooterTotalSizeOffset);
  footer->body_size = DecodeFixed64(raw_footer + kFooterBodySizeOffset);
  footer->restart_count =
      DecodeFixed64(raw_footer + kFooterRestartCountOffset);
  footer->restart_array_offset =
      DecodeFixed64(raw_footer + kFooterRestartArrayOffsetOffset);
  footer->kv_count = DecodeFixed64(raw_footer + kFooterKvCountOffset);
  return Validate(*footer, table_aligned_size);
}

Status NoFDBSSTableFooterCodec::Validate(const NoFDBSSTableFooter& footer,
                                         uint64_t table_aligned_size) {
  if (table_aligned_size < NoFDBSSTableFormat::kFooterSize) {
    return Status::Corruption("NoFDB SSTable aligned size is too small");
  }
  if (footer.version != NoFDBSSTableFormatVersion::kTailIndexV2) {
    return Status::Corruption("NoFDB SSTable unsupported format version");
  }
  if (footer.total_size != table_aligned_size) {
    return Status::Corruption("NoFDB SSTable total size mismatch");
  }
  if (footer.body_size == 0 || footer.restart_count == 0 ||
      footer.kv_count == 0) {
    return Status::Corruption("NoFDB SSTable has empty body or index");
  }
  if (footer.restart_array_offset < footer.body_size) {
    return Status::Corruption("NoFDB SSTable restart array overlaps body");
  }
  if (footer.restart_count > table_aligned_size / sizeof(uint64_t)) {
    return Status::Corruption("NoFDB SSTable restart array count overflow");
  }
  const uint64_t restart_bytes = footer.restart_count * sizeof(uint64_t);
  if (footer.restart_array_offset > table_aligned_size ||
      restart_bytes > table_aligned_size - footer.restart_array_offset ||
      footer.restart_array_offset + restart_bytes >
          table_aligned_size - NoFDBSSTableFormat::kFooterSize) {
    return Status::Corruption("NoFDB SSTable restart array out of bounds");
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
