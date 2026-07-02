#include "db/nofdb/index/nofdb_version_edit.h"

#include <atomic>

#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/rocksdb_namespace.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
NoFDBVersionEdit::NoFDBVersionEdit() { Clear(); }

void NoFDBVersionEdit::Clear() {
  last_sequence_ = 0;
  has_last_sequence_ = false;
  new_ss_.clear();
  deleted_ss_.clear();
  deleted_ss_pers_.clear();
  removed_deleted_ss_.clear();
  deleted_range_ = std::make_pair(0, 0);  // stub
  has_deleted_range_ = false;
  compact_pointers_.clear();
  fragmented_data_.clear();
  has_fragmented_data_ = false;
  has_comparator_ = false;
  comparator_.clear();
  has_next_ss_number = false;
  ss_number = 0;
  owner_wal_state_ = NoFDBWALRecoveredState();
  has_owner_wal_state_ = false;
}

void NoFDBVersionEdit::AddSSDefinition(const uint8_t level,
                                       const SSMetaData& meta) {
  SSMetaData f;
  assert(level == meta.level);
  f.version_no = meta.version_no;
  f.level = level;
  if (level == 0)
  {
    f.L0.parallel_no = meta.L0.parallel_no;
    f.L0.version_no = meta.L0.version_no;
  }
  SSMetaData::SetLBAInfo(&f, meta.LBAInfo.lba_start_, meta.LBAInfo.lba_end_);
  f.kv_count = meta.kv_count;
  SSMetaData::SetLBAOffset(&f, meta.LBAInfo.lba_offset_);
  f.smallest = meta.smallest;
  f.largest = meta.largest;
  f.runtime_index = std::atomic_load_explicit(&meta.runtime_index,
                                              std::memory_order_acquire);
  f.runtime_index_mutex = meta.runtime_index_mutex;
  //NOFDB_LOG_DEBUG("DEBUG: Adding SSTable %lu %lu %lu \n", f.version_no, f.LBAInfo.lba_start_, f.LBAInfo.lba_offset_);
  new_ss_.push_back(std::make_pair(level, f));
}

void NoFDBVersionEdit::RemoveSSDefinition(const uint8_t level,
                                          const SSMetaData& meta) {
  deleted_ss_.insert(std::make_pair(level, meta.version_no));
  SSMetaData deleted = meta;
  deleted.runtime_index.reset();
  deleted_ss_pers_.push_back(std::make_pair(level, deleted));
}

void NoFDBVersionEdit::RemoveSSDefinitionOnlyMeta(const uint8_t level,
                                                  const SSMetaData& meta) {
  deleted_ss_.insert(std::make_pair(level, meta.version_no));
}

void NoFDBVersionEdit::RemoveDeletedSSTable(uint8_t level,
                                            const SSMetaData& meta) {
  assert(level < NoFDBConfig::level_count);
  removed_deleted_ss_.insert(std::make_pair(level, meta.version_no));
}

void NoFDBVersionEdit::SetOwnerWALState(
    const NoFDBWALRecoveredState& state) {
  owner_wal_state_ = state;
  has_owner_wal_state_ = true;
}

// For debugging
// #define VERSION_LEAK 1
// #define VERSION_LEAK_SS 1

void NoFDBVersionEdit::EncodeTo(std::string* dst) const {
#ifdef VERSION_LEAK
  uint64_t debug_version_leak_ = 0;
  uint64_t debug_ss_leak_ = 0;
#endif
  // comparator
  if (has_comparator_) {
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kComparator));
    PutLengthPrefixedSlice(dst, comparator_);
  }
  // last sequence
  if (has_last_sequence_) {
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kLastSequence));
    PutVarint64(dst, last_sequence_);
  }

  if (has_next_ss_number) {
    PutVarint32(dst,
                static_cast<uint32_t>(NoFDBVersionTag::kNextSSTableNumber));
    PutVarint64(dst, ss_number);
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size();
  NOFDB_LOG_DEBUG("DEBUG LEAK begin data %lu \n", debug_version_leak_);
#endif

  // compaction pointers
  for (size_t i = 0; i < compact_pointers_.size(); i++) {
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kCompactPointer));
    PutFixed8(dst, compact_pointers_[i].first);  // level
    PutLengthPrefixedSlice(dst, compact_pointers_[i].second.Encode());
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size() - debug_version_leak_;
  NOFDB_LOG_DEBUG("DEBUG LEAK compaction pointers %lu \n", debug_version_leak_);
#endif

  // deleted range
  if (has_deleted_range_) {
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kDeletedRange));
    PutVarint64(dst, deleted_range_.first);   // range first
    PutVarint64(dst, deleted_range_.second);  // range last
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size() - debug_version_leak_;
  NOFDB_LOG_DEBUG("DEBUG LEAK begin deleted ranges %lu \n",
                  debug_version_leak_);
#endif

  // deleted LN
  for (auto del : deleted_ss_pers_) 
  {
    const uint8_t level = del.first;
    const SSMetaData& m = del.second;
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kDeletedSSTable));
    PutFixed8(dst, level);  // level
    PutVarint64(dst, m.version_no);
    if (level == 0)
    {
      PutFixed8(dst, m.L0.parallel_no);
      PutVarint64(dst, m.L0.version_no);
    }
    PutVarint64(dst, m.LBAInfo.lba_start_);
    PutVarint64(dst, m.LBAInfo.lba_end_);
    PutVarint64(dst, m.LBAInfo.lba_count_);
    PutVarint64(dst, m.LBAInfo.lba_offset_);
    PutFixed8(dst, m.level);
    PutVarint64(dst, m.kv_count);
    PutLengthPrefixedSlice(dst, m.smallest.Encode());
    PutLengthPrefixedSlice(dst, m.largest.Encode());
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size() - debug_version_leak_;
  NOFDB_LOG_DEBUG("DEBUG LEAK deleted LN %lu \n", debug_version_leak_);
#endif

  // new files
  DeletedZoneSet::iterator it;
  for (size_t i = 0; i < new_ss_.size(); i++) {
    const SSMetaData& m = new_ss_[i].second;
    const uint64_t level = new_ss_[i].first;
    if (deleted_ss_.count(std::make_pair(level, m.version_no)) > 0) {
      continue;
    }
#ifdef VERSION_LEAK_SS
    debug_ss_leak_ = dst->size();
#endif
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kNewSSTable));
    PutFixed8(dst, level);  // level
    PutVarint64(dst, m.version_no);
    if (new_ss_[i].first == 0)
    {
      PutFixed8(dst, m.L0.parallel_no);
      PutVarint64(dst, m.L0.version_no);
    }
    PutVarint64(dst, m.LBAInfo.lba_start_);
    PutVarint64(dst, m.LBAInfo.lba_end_);
    PutVarint64(dst, m.LBAInfo.lba_count_);
    PutVarint64(dst, m.LBAInfo.lba_offset_);
    PutFixed8(dst, m.level);
    PutVarint64(dst, m.kv_count);
    PutLengthPrefixedSlice(dst, m.smallest.Encode());
    PutLengthPrefixedSlice(dst, m.largest.Encode());
#ifdef VERSION_LEAK_SS
    debug_ss_leak_ = dst->size() - debug_ss_leak_;
    printf("DEBUG LEAK file  %lu \n", debug_ss_leak_);
#endif
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size() - debug_version_leak_;
  NOFDB_LOG_DEBUG("DEBUG LEAK new files %lu \n", debug_version_leak_);
#endif

  // Fragmented logs
  if (has_fragmented_data_) 
  {
    PutVarint32(dst, static_cast<uint32_t>(NoFDBVersionTag::kFragmentedData));
    PutLengthPrefixedSlice(dst, Slice(fragmented_data_));
  }

#ifdef VERSION_LEAK
  debug_version_leak_ = dst->size() - debug_version_leak_;
  NOFDB_LOG_DEBUG("DEBUG LEAK fragmented logs %lu \n", debug_version_leak_);
#endif
}

static bool GetInternalKey(Slice* input, InternalKey* dst) {
  Slice str;
  if (GetLengthPrefixedSlice(input, &str)) {
    dst->DecodeFrom(str);
    return true;
  } else {
    return false;
  }
}

static bool GetLevel(Slice* input, uint8_t* level) {
  uint8_t v;
  if (GetFixed8(input, &v) && v < NoFDBConfig::level_count) {
    *level = v;
    return true;
  } else {
    return false;
  }
}

static bool DecodeL0(Slice* input, SSMetaData* m) 
{
  return GetVarint64(input, &m->version_no) && 
         GetFixed8(input, &m->L0.parallel_no) &&
         GetVarint64(input, &m->L0.version_no) &&
         GetVarint64(input, &m->LBAInfo.lba_start_) &&
         GetVarint64(input, &m->LBAInfo.lba_end_) &&
         GetVarint64(input, &m->LBAInfo.lba_count_) && 
         GetVarint64(input, &m->LBAInfo.lba_offset_) &&
         GetFixed8(input, &m->level) && 
         GetVarint64(input, &m->kv_count) &&
         GetInternalKey(input, &m->smallest) &&
         GetInternalKey(input, &m->largest);
}

static bool DecodeLN(Slice* input, SSMetaData* m) 
{
  return GetVarint64(input, &m->version_no) && 
         GetVarint64(input, &m->LBAInfo.lba_start_) &&
         GetVarint64(input, &m->LBAInfo.lba_end_) &&
         GetVarint64(input, &m->LBAInfo.lba_count_) && 
         GetVarint64(input, &m->LBAInfo.lba_offset_) &&
         GetFixed8(input, &m->level) && 
         GetVarint64(input, &m->kv_count) &&
         GetInternalKey(input, &m->smallest) &&
         GetInternalKey(input, &m->largest);
}

static bool DecodeLevel(Slice* input, uint8_t level, SSMetaData* m) {
  if (level == 0) {
    return DecodeL0(input, m);
  } else {
    return DecodeLN(input, m);
  }
}

Status NoFDBVersionEdit::DecodeFrom(const Slice& src) {
  const char* msg = nullptr;
  Slice input = Slice(src);
  uint32_t tag;
  NoFDBVersionTag versiontag;
  Slice str;
  uint8_t level;
  uint64_t number;
  uint64_t number_second;
  Slice frag;
  SSMetaData m;
  InternalKey key;

  while (msg == nullptr && GetVarint32(&input, &tag)) {
    versiontag = static_cast<NoFDBVersionTag>(tag);
    switch (versiontag) {
      case NoFDBVersionTag::kComparator:
        if (GetLengthPrefixedSlice(&input, &str)) {
          comparator_ = str.ToString();
          has_comparator_ = true;
        } else {
          msg = "comparator name";
        }
        break;
      case NoFDBVersionTag::kLastSequence:
        if (GetVarint64(&input, &last_sequence_)) {
          has_last_sequence_ = true;
        } else {
          msg = "last sequence number";
        }
        break;
      case NoFDBVersionTag::kNextSSTableNumber:
        if (GetVarint64(&input, &ss_number)) {
          has_next_ss_number = true;
        } else {
          msg = "next ss number";
        }
        break;
      case NoFDBVersionTag::kDeletedRange:
        if (GetVarint64(&input, &number) &&
            GetVarint64(&input, &number_second)) {
          deleted_range_ = std::make_pair(number, number_second);
          has_deleted_range_ = true;
        } else {
          msg = "deleted sstable range";
        }
        break;
      case NoFDBVersionTag::kDeletedSSTable:
        if (GetLevel(&input, &level) && DecodeLevel(&input, level, &m)) {
          deleted_ss_pers_.push_back(std::make_pair(level, m));
        } else {
          msg = "deleted sstable entry";
        }
        break;
      case NoFDBVersionTag::kNewSSTable:
        if (GetLevel(&input, &level) && DecodeLevel(&input, level, &m)) {
          new_ss_.push_back(std::make_pair(level, m));
        } else {
          msg = "new sstable entry";
        }
        break;
      case NoFDBVersionTag::kCompactPointer:
        if (GetLevel(&input, &level) && GetInternalKey(&input, &key)) {
          compact_pointers_.push_back(std::make_pair(level, key));
        } else {
          msg = "compaction pointer";
        }
        break;
      case NoFDBVersionTag::kFragmentedData:
        frag.clear();
        if (GetLengthPrefixedSlice(&input, &frag)) {
          fragmented_data_ = frag.ToString();
          has_fragmented_data_ = true;
        } else {
          msg = "fragmented log";
        }
        break;
      default:
        msg = "unknown or unsupported tag";
        break;
    }
  }
  if (msg == nullptr && !input.empty()) {
    msg = "invalid tag";
  }
  if (msg != nullptr) {
    return Status::Corruption("VersionEdit", msg);
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
