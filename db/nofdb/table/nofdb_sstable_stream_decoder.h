#ifndef NOFDB_SSTABLE_STREAM_DECODER_H
#define NOFDB_SSTABLE_STREAM_DECODER_H

#include <cstdint>
#include <string>
#include <vector>

#include "db/nofdb/table/nofdb_sstable_footer.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBSSTableStreamDecodeStatus : uint8_t {
  kReady = 0,
  kNeedMoreInput,
  kExhausted,
  kError,
};

struct NoFDBSSTableStreamEntry {
  Slice key;
  Slice value;
  uint64_t entry_body_offset = 0;
  uint64_t value_body_offset = 0;
  uint32_t value_length = 0;
  bool value_copied_to_spill = false;
};

class NoFDBSSTableStreamDecoder {
 public:
  NoFDBSSTableStreamDecoder() = default;
  NoFDBSSTableStreamDecoder(const NoFDBSSTableStreamDecoder&) = delete;
  NoFDBSSTableStreamDecoder& operator=(
      const NoFDBSSTableStreamDecoder&) = delete;
  ~NoFDBSSTableStreamDecoder() = default;

  Status Reset(const NoFDBSSTableFooter& footer,
               uint64_t spill_capacity_bytes);
  Status SetWindow(uint64_t body_offset, const char* data,
                   uint64_t valid_body_bytes);
  void ClearWindow();
  NoFDBSSTableStreamDecodeStatus Next(NoFDBSSTableStreamEntry* entry,
                                      Status* error);

  uint64_t next_body_offset() const { return next_body_offset_; }
  const NoFDBSSTableStreamEntry& current() const { return current_; }
  bool exhausted() const { return next_body_offset_ >= footer_.body_size; }
  bool has_split_entry() const { return has_split_entry_; }

 private:
  enum class VarintResult : uint8_t {
    kComplete = 0,
    kNeedMoreInput,
    kCorrupt,
  };

  enum class ParseResult : uint8_t {
    kComplete = 0,
    kNeedMoreInput,
    kCorrupt,
  };

  struct ParsedHeader {
    uint32_t shared = 0;
    uint32_t non_shared = 0;
    uint32_t value_length = 0;
    uint64_t header_bytes = 0;
    uint64_t required_entry_bytes = 0;
  };

  static VarintResult ParseVarint32(const char* data, uint64_t size,
                                    uint64_t* pos, uint32_t* value);

  ParseResult ParseHeader(const char* data, uint64_t size,
                          ParsedHeader* header, Status* error) const;
  NoFDBSSTableStreamDecodeStatus DecodeCompleteEntry(
      const char* data, uint64_t entry_bytes, uint64_t entry_body_offset,
      bool value_copied_to_spill, NoFDBSSTableStreamEntry* entry,
      Status* error);
  NoFDBSSTableStreamDecodeStatus DecodeSplitEntry(
      NoFDBSSTableStreamEntry* entry, Status* error);
  NoFDBSSTableStreamDecodeStatus BeginSplitEntry(uint64_t window_pos,
                                                 NoFDBSSTableStreamEntry* entry,
                                                 Status* error);
  uint64_t AppendWindowBytesToSpill(uint64_t max_bytes);
  bool WindowContains(uint64_t body_offset) const;
  uint64_t WindowEnd() const {
    return window_body_offset_ + window_valid_body_bytes_;
  }

  NoFDBSSTableFooter footer_;
  uint64_t spill_capacity_bytes_ = 0;
  const char* window_data_ = nullptr;
  uint64_t window_body_offset_ = 0;
  uint64_t window_valid_body_bytes_ = 0;
  uint64_t next_body_offset_ = 0;
  bool initialized_ = false;
  bool has_split_entry_ = false;
  uint64_t split_entry_body_offset_ = 0;
  std::vector<char> spill_;
  std::string key_scratch_;
  std::string last_key_;
  NoFDBSSTableStreamEntry current_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_SSTABLE_STREAM_DECODER_H
