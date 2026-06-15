#ifndef NOFDB_METADATA_CODEC_H
#define NOFDB_METADATA_CODEC_H

#include <cstdint>

#include "db/nofdb/meta/nofdb_metadata_record.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace nofdb_metadata {

uint64_t AlignMetadataSize(uint64_t size, uint64_t block_size);
uint64_t LengthPrefixedSliceSize(const Slice& value);
uint64_t SSTableMetadataEntrySize(
    const NoFDBSSTableMetadataEntryView& entry);

Status EncodeCheckpointRecord(
    const NoFDBMetadataCheckpointHeader& header, const Slice& body,
    uint64_t block_size, char* out, uint64_t capacity,
    uint64_t* logical_len, uint64_t* aligned_len);
Status DecodeCheckpointHeader(const char* data, uint64_t available_bytes,
                              uint64_t block_size,
                              NoFDBMetadataCheckpointHeader* header);

Status EncodeDeltaRecord(const NoFDBMetadataDeltaHeader& header,
                         const Slice& body, uint64_t block_size, char* out,
                         uint64_t capacity, uint64_t* logical_len,
                         uint64_t* aligned_len);
Status DecodeDeltaHeader(const char* data, uint64_t available_bytes,
                         uint64_t block_size,
                         NoFDBMetadataDeltaHeader* header);

Status EncodeSectionHeader(const NoFDBMetadataSectionHeader& header,
                           char* out, uint64_t capacity,
                           uint64_t* encoded_len);
Status DecodeSectionHeader(const Slice& input, uint64_t* offset,
                           NoFDBMetadataSectionHeader* header);

Status EncodeSSTableMetadataEntry(
    const NoFDBSSTableMetadataEntryView& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len);
Status DecodeSSTableMetadataEntry(const Slice& input, uint64_t* offset,
                                  NoFDBSSTableMetadataEntryView* entry);

Status EncodeAllocatorStateHeader(const NoFDBAllocatorStateHeader& header,
                                  char* out, uint64_t capacity,
                                  uint64_t* encoded_len);
Status DecodeAllocatorStateHeader(const Slice& input, uint64_t* offset,
                                  NoFDBAllocatorStateHeader* header);

Status EncodeAllocatorDeltaOp(const NoFDBAllocatorDeltaOp& op, char* out,
                              uint64_t capacity, uint64_t* encoded_len);
Status DecodeAllocatorDeltaOp(const Slice& input, uint64_t* offset,
                              NoFDBAllocatorDeltaOp* op);

Status EncodeOwnerWALStateFixedEntry(
    const NoFDBOwnerWALStateFixedEntry& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len);
Status DecodeOwnerWALStateFixedEntry(const Slice& input, uint64_t* offset,
                                     NoFDBOwnerWALStateFixedEntry* entry);

Status EncodeOwnerWALEpochStateEntry(
    const NoFDBOwnerWALEpochStateEntry& entry, char* out, uint64_t capacity,
    uint64_t* encoded_len);
Status DecodeOwnerWALEpochStateEntry(const Slice& input, uint64_t* offset,
                                     NoFDBOwnerWALEpochStateEntry* entry);

}  // namespace nofdb_metadata
}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_METADATA_CODEC_H

