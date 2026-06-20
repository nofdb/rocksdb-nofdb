#ifndef NOFDB_VERSION_EDIT_H
#define NOFDB_VERSION_EDIT_H

#include <set>
#include <utility>
#include <vector>

#include "db/dbformat.h"
#include "db/nofdb/index/nofdb_version.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/wal/nofdb_wal_state.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/coding_lean.h"

namespace ROCKSDB_NAMESPACE {

typedef std::set<std::pair<uint8_t, uint64_t>> DeletedZoneSet;
typedef std::pair<uint64_t, uint64_t> DeletedZoneRange;
/**
 * @brief Prepares the changes to the index structure to allow for CoW behaviour
 * for the index.
 */
class NoFDBVersionEdit {
 public:
  NoFDBVersionEdit();
  ~NoFDBVersionEdit() = default;
  void Clear();

  // SSTables
  void AddSSDefinition(const uint8_t level, const SSMetaData& meta);
  void RemoveSSDefinition(const uint8_t level, const SSMetaData& meta);
  void RemoveSSDefinitionOnlyMeta(const uint8_t level,
                                  const SSMetaData& meta);

  // Used for persistency logic
  void EncodeTo(std::string* dst) const;
  Status DecodeFrom(const Slice& src);

  // Setters
  void SetLastSequence(const SequenceNumber seq) {
    has_last_sequence_ = true;
    last_sequence_ = seq;
  }
  void SetComparatorName(const Slice& name) {
    has_comparator_ = true;
    comparator_ = name.ToString();
  }
  void SetSSNumber(const uint64_t num) {
    has_next_ss_number = true;
    ss_number = num;
  }
  void SetCompactPointer(uint8_t level, const InternalKey& key) {
    compact_pointers_.push_back(std::make_pair(level, key));
  }
  void AddDeletedRange(const std::pair<uint64_t, uint64_t>& range) {
    deleted_range_ = range;
    has_deleted_range_ = true;
  }
  void AddFragmentedData(const Slice& fragmented_data) {
    // Important! Do use strings as Slice copies will not work correctly with
    // strings holding calloced C-strings...
    fragmented_data_ = fragmented_data.ToString();
    has_fragmented_data_ = true;
  }
  void AddDeletedSSTable(uint8_t level, const SSMetaData& meta) {
    SSMetaData deleted = meta;
    deleted.runtime_index.reset();
    deleted_ss_pers_.push_back(std::make_pair(level, deleted));
  }
  void RemoveDeletedSSTable(uint8_t level, const SSMetaData& meta);
  void SetOwnerWALState(const NoFDBWALRecoveredState& state);

 private:
  friend class NoFDBVersionSet;
  friend class NoFDBL0CompactionTask;
  friend class NoFDBL0ReclaimTask;
  friend class NoFDBLNCompactionTask;
  friend class NoFDBLNReclaimTask;

  std::vector<std::pair<uint8_t, SSMetaData>> new_ss_;
  DeletedZoneSet deleted_ss_;
  std::string fragmented_data_;
  bool has_fragmented_data_;
  DeletedZoneRange deleted_range_;
  bool has_deleted_range_;
  std::vector<std::pair<uint8_t, SSMetaData>> deleted_ss_pers_;
  DeletedZoneSet removed_deleted_ss_;

  std::vector<std::pair<uint8_t, InternalKey>> compact_pointers_;

  SequenceNumber last_sequence_;
  bool has_last_sequence_;
  std::string comparator_;
  bool has_comparator_;
  uint64_t ss_number;
  bool has_next_ss_number;
  NoFDBWALRecoveredState owner_wal_state_;
  bool has_owner_wal_state_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_VERSION_EDIT_H
