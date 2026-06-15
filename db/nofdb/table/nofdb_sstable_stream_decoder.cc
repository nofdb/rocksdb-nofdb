#include "db/nofdb/table/nofdb_sstable_stream_decoder.h"

#include <algorithm>
#include <cstddef>
#include <limits>

#include "port/port.h"
#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {

Status NoFDBSSTableStreamDecoder::Reset(
    const NoFDBSSTableFooter& footer, uint64_t spill_capacity_bytes) {
  Status s = NoFDBSSTableFooterCodec::Validate(footer, footer.total_size);
  if (!s.ok()) {
    return s;
  }
  if (spill_capacity_bytes == 0) {
    return Status::InvalidArgument("NoFDB SSTable stream spill is empty");
  }
  if (spill_capacity_bytes > std::numeric_limits<size_t>::max()) {
    return Status::InvalidArgument("NoFDB SSTable stream spill is too large");
  }
  footer_ = footer;
  spill_capacity_bytes_ = spill_capacity_bytes;
  window_data_ = nullptr;
  window_body_offset_ = 0;
  window_valid_body_bytes_ = 0;
  next_body_offset_ = 0;
  has_split_entry_ = false;
  split_entry_body_offset_ = 0;
  spill_.clear();
  spill_.reserve(static_cast<size_t>(spill_capacity_bytes_));
  key_scratch_.clear();
  last_key_.clear();
  current_ = NoFDBSSTableStreamEntry();
  initialized_ = true;
  return Status::OK();
}

Status NoFDBSSTableStreamDecoder::SetWindow(uint64_t body_offset,
                                            const char* data,
                                            uint64_t valid_body_bytes) {
  if (!initialized_) {
    return Status::InvalidArgument("NoFDB SSTable stream is not initialized");
  }
  if (valid_body_bytes == 0) {
    return Status::InvalidArgument("NoFDB SSTable stream window is empty");
  }
  if (data == nullptr) {
    return Status::InvalidArgument("NoFDB SSTable stream window is null");
  }
  if (body_offset > footer_.body_size ||
      valid_body_bytes > footer_.body_size - body_offset) {
    return Status::InvalidArgument("NoFDB SSTable stream window out of body");
  }
  if (next_body_offset_ < body_offset ||
      next_body_offset_ > body_offset + valid_body_bytes) {
    return Status::InvalidArgument(
        "NoFDB SSTable stream window is not contiguous");
  }
  window_data_ = data;
  window_body_offset_ = body_offset;
  window_valid_body_bytes_ = valid_body_bytes;
  return Status::OK();
}

void NoFDBSSTableStreamDecoder::ClearWindow() {
  window_data_ = nullptr;
  window_body_offset_ = 0;
  window_valid_body_bytes_ = 0;
}

NoFDBSSTableStreamDecoder::VarintResult
NoFDBSSTableStreamDecoder::ParseVarint32(const char* data, uint64_t size,
                                         uint64_t* pos, uint32_t* value) {
  if (data == nullptr || pos == nullptr || value == nullptr) {
    return VarintResult::kCorrupt;
  }
  uint32_t result = 0;
  for (uint32_t shift = 0; shift <= 28; shift += 7) {
    if (*pos >= size) {
      return VarintResult::kNeedMoreInput;
    }
    const unsigned char byte = static_cast<unsigned char>(data[*pos]);
    ++(*pos);
    if (shift == 28 && (byte & 0xf0U) != 0) {
      return VarintResult::kCorrupt;
    }
    result |= static_cast<uint32_t>(byte & 0x7fU) << shift;
    if ((byte & 0x80U) == 0) {
      *value = result;
      return VarintResult::kComplete;
    }
  }
  return VarintResult::kCorrupt;
}

NoFDBSSTableStreamDecoder::ParseResult
NoFDBSSTableStreamDecoder::ParseHeader(const char* data, uint64_t size,
                                       ParsedHeader* header,
                                       Status* error) const {
  if (header == nullptr) {
    if (error != nullptr) {
      *error = Status::InvalidArgument("NoFDB stream header output is null");
    }
    return ParseResult::kCorrupt;
  }
  *header = ParsedHeader();

  uint64_t pos = 0;
  VarintResult result = ParseVarint32(data, size, &pos, &header->shared);
  if (result == VarintResult::kNeedMoreInput) {
    return ParseResult::kNeedMoreInput;
  }
  if (result == VarintResult::kCorrupt) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable bad shared prefix varint");
    }
    return ParseResult::kCorrupt;
  }

  result = ParseVarint32(data, size, &pos, &header->non_shared);
  if (result == VarintResult::kNeedMoreInput) {
    return ParseResult::kNeedMoreInput;
  }
  if (result == VarintResult::kCorrupt) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable bad key delta varint");
    }
    return ParseResult::kCorrupt;
  }

  result = ParseVarint32(data, size, &pos, &header->value_length);
  if (result == VarintResult::kNeedMoreInput) {
    return ParseResult::kNeedMoreInput;
  }
  if (result == VarintResult::kCorrupt) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable bad value length varint");
    }
    return ParseResult::kCorrupt;
  }

  header->header_bytes = pos;
  const uint64_t payload_bytes =
      static_cast<uint64_t>(header->non_shared) + header->value_length;
  if (payload_bytes >
      std::numeric_limits<uint64_t>::max() - header->header_bytes) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable entry size overflow");
    }
    return ParseResult::kCorrupt;
  }
  header->required_entry_bytes = header->header_bytes + payload_bytes;
  if (size < header->required_entry_bytes) {
    return ParseResult::kNeedMoreInput;
  }
  return ParseResult::kComplete;
}

NoFDBSSTableStreamDecodeStatus
NoFDBSSTableStreamDecoder::DecodeCompleteEntry(
    const char* data, uint64_t entry_bytes, uint64_t entry_body_offset,
    bool value_copied_to_spill, NoFDBSSTableStreamEntry* entry,
    Status* error) {
  ParsedHeader header;
  const ParseResult parsed = ParseHeader(data, entry_bytes, &header, error);
  if (parsed != ParseResult::kComplete) {
    if (parsed == ParseResult::kNeedMoreInput && error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable incomplete stream entry");
    }
    return NoFDBSSTableStreamDecodeStatus::kError;
  }
  if (header.shared > last_key_.size()) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable shared prefix overflow");
    }
    return NoFDBSSTableStreamDecodeStatus::kError;
  }

  const char* key_delta = data + header.header_bytes;
  const char* value_data = key_delta + header.non_shared;
  key_scratch_.assign(last_key_.data(), header.shared);
  key_scratch_.append(key_delta, header.non_shared);
  if (key_scratch_.size() < kNumInternalBytes) {
    if (error != nullptr) {
      *error = Status::Corruption("NoFDB SSTable internal key is too small");
    }
    return NoFDBSSTableStreamDecodeStatus::kError;
  }

  last_key_.assign(key_scratch_.data(), key_scratch_.size());
  current_.key = Slice(last_key_.data(), last_key_.size());
  current_.value = Slice(value_data, header.value_length);
  current_.entry_body_offset = entry_body_offset;
  current_.value_body_offset =
      entry_body_offset + header.header_bytes + header.non_shared;
  current_.value_length = header.value_length;
  current_.value_copied_to_spill = value_copied_to_spill;
  next_body_offset_ = entry_body_offset + header.required_entry_bytes;
  if (entry != nullptr) {
    *entry = current_;
  }
  return NoFDBSSTableStreamDecodeStatus::kReady;
}

uint64_t NoFDBSSTableStreamDecoder::AppendWindowBytesToSpill(
    uint64_t max_bytes) {
  if (max_bytes == 0 || !WindowContains(next_body_offset_)) {
    return 0;
  }
  const uint64_t window_pos = next_body_offset_ - window_body_offset_;
  const uint64_t window_available = window_valid_body_bytes_ - window_pos;
  const uint64_t spill_available = spill_capacity_bytes_ - spill_.size();
  const uint64_t bytes =
      std::min<uint64_t>(max_bytes, std::min(window_available, spill_available));
  if (bytes == 0) {
    return 0;
  }
  const char* src = window_data_ + window_pos;
  spill_.insert(spill_.end(), src, src + bytes);
  next_body_offset_ += bytes;
  return bytes;
}

NoFDBSSTableStreamDecodeStatus
NoFDBSSTableStreamDecoder::DecodeSplitEntry(
    NoFDBSSTableStreamEntry* entry, Status* error) {
  while (true) {
    ParsedHeader header;
    const ParseResult parsed =
        ParseHeader(spill_.data(), spill_.size(), &header, error);
    if (parsed == ParseResult::kCorrupt) {
      return NoFDBSSTableStreamDecodeStatus::kError;
    }
    if (parsed == ParseResult::kNeedMoreInput) {
      if (spill_.size() >= spill_capacity_bytes_) {
        if (error != nullptr) {
          *error =
              Status::NoSpace("NoFDB SSTable stream spill buffer exhausted");
        }
        return NoFDBSSTableStreamDecodeStatus::kError;
      }
      const uint64_t target =
          std::min<uint64_t>(spill_capacity_bytes_, spill_.size() + 1);
      const uint64_t appended = AppendWindowBytesToSpill(target - spill_.size());
      if (appended == 0) {
        return NoFDBSSTableStreamDecodeStatus::kNeedMoreInput;
      }
      continue;
    }

    if (header.required_entry_bytes > spill_capacity_bytes_) {
      if (error != nullptr) {
        *error = Status::NoSpace(
            "NoFDB SSTable stream split entry exceeds spill buffer");
      }
      return NoFDBSSTableStreamDecodeStatus::kError;
    }
    if (spill_.size() < header.required_entry_bytes) {
      const uint64_t appended =
          AppendWindowBytesToSpill(header.required_entry_bytes - spill_.size());
      if (appended == 0) {
        return NoFDBSSTableStreamDecodeStatus::kNeedMoreInput;
      }
      continue;
    }

    const uint64_t entry_bytes = header.required_entry_bytes;
    has_split_entry_ = false;
    NoFDBSSTableStreamDecodeStatus result = DecodeCompleteEntry(
        spill_.data(), entry_bytes, split_entry_body_offset_, true, entry,
        error);
    spill_.clear();
    return result;
  }
}

NoFDBSSTableStreamDecodeStatus
NoFDBSSTableStreamDecoder::BeginSplitEntry(
    uint64_t window_pos, NoFDBSSTableStreamEntry* entry, Status* error) {
  (void)entry;
  if (has_split_entry_) {
    return DecodeSplitEntry(entry, error);
  }
  if (window_pos >= window_valid_body_bytes_) {
    return NoFDBSSTableStreamDecodeStatus::kNeedMoreInput;
  }
  const uint64_t available = window_valid_body_bytes_ - window_pos;
  if (available > spill_capacity_bytes_) {
    if (error != nullptr) {
      *error =
          Status::NoSpace("NoFDB SSTable stream spill buffer exhausted");
    }
    return NoFDBSSTableStreamDecodeStatus::kError;
  }
  split_entry_body_offset_ = next_body_offset_;
  has_split_entry_ = true;
  spill_.clear();
  const char* src = window_data_ + window_pos;
  spill_.insert(spill_.end(), src, src + available);
  next_body_offset_ = WindowEnd();
  return NoFDBSSTableStreamDecodeStatus::kNeedMoreInput;
}

bool NoFDBSSTableStreamDecoder::WindowContains(uint64_t body_offset) const {
  return window_data_ != nullptr && body_offset >= window_body_offset_ &&
         body_offset < WindowEnd();
}

NoFDBSSTableStreamDecodeStatus NoFDBSSTableStreamDecoder::Next(
    NoFDBSSTableStreamEntry* entry, Status* error) {
  if (error != nullptr) {
    *error = Status::OK();
  }
  if (!initialized_) {
    if (error != nullptr) {
      *error = Status::InvalidArgument("NoFDB SSTable stream is not reset");
    }
    return NoFDBSSTableStreamDecodeStatus::kError;
  }
  if (has_split_entry_) {
    return DecodeSplitEntry(entry, error);
  }
  if (next_body_offset_ >= footer_.body_size) {
    return NoFDBSSTableStreamDecodeStatus::kExhausted;
  }
  if (!WindowContains(next_body_offset_)) {
    return NoFDBSSTableStreamDecodeStatus::kNeedMoreInput;
  }

  const uint64_t window_pos = next_body_offset_ - window_body_offset_;
  const char* entry_data = window_data_ + window_pos;
  const uint64_t available = window_valid_body_bytes_ - window_pos;
  ParsedHeader header;
  const ParseResult parsed = ParseHeader(entry_data, available, &header, error);
  if (parsed == ParseResult::kCorrupt) {
    return NoFDBSSTableStreamDecodeStatus::kError;
  }
  if (parsed == ParseResult::kNeedMoreInput) {
    return BeginSplitEntry(window_pos, entry, error);
  }

  return DecodeCompleteEntry(entry_data, header.required_entry_bytes,
                             next_body_offset_, false, entry, error);
}

}  // namespace ROCKSDB_NAMESPACE
