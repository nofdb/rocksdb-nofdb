#ifndef NOFDB_VERSION_H
#define NOFDB_VERSION_H

#include "db/dbformat.h"
#include "db/lookup_key.h"
#include "db/nofdb/nofdb_config_default.h"

#include "db/nofdb/meta/nofdb_manifest.h"
#include "db/nofdb/read/nofdb_read_plan.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
  
// Prevent issues with cycles
class NoFDBVersionEdit;
class NoFDBVersion;
class NoFDBVersionSet;
class NoFDBCompaction;

enum class NoFDBCommitTag : uint32_t { kEdit = 1, kSSManager = 2, kClosing = 3 };

enum class NoFDBVersionTag : uint32_t {
  kComparator = 1,
  kLogNumber = 2,
  kNextSSTableNumber = 3,
  kLastSequence = 4,
  kCompactPointer = 5,
  kDeletedSSTable = 6,
  kNewSSTable = 7,
  /* what = 8,*/
  kPrevLogNumber = 9,
  kDeletedRange = 0xa,
  kFragmentedData = 0xb
};

/**
 * @brief Readonly index structure that allows reading SSTables from ZNS.
 */
class NoFDBVersion : public RefCounter {
 public:
  void Clear();
  Status Get(const ReadOptions& options, const LookupKey& key,
             std::string* value);
  Status BuildPointReadPlan(const ReadOptions& options, const LookupKey& key,
                            NoFDBReadPlan* plan);
  void GetOverlappingInputs(uint8_t level, const InternalKey* begin,
                            const InternalKey* end,
                            std::vector<SSMetaData*>* inputs);
  static Iterator* GetLNIterator(void* arg, const Slice& file_value,
                                 const Comparator* cmp);
  void GetIterator(const ReadOptions& options, std::vector<Iterator*>& sst_iters, const LookupKey& lkey);
  inline uint8_t CompactionLevel() const { return compaction_level_; }

 private:
  friend class NoFDBVersionSet;
  friend class NoFDBCompaction;

  // Managed by friend classes (NoFDBVersionSet)
  NoFDBVersion();
  explicit NoFDBVersion(NoFDBVersionSet* vset);
  ~NoFDBVersion();

  // FIXME: Do not use this function! It is broken and will not be maintained
  // void AddIterators(const ReadOptions& options, std::vector<Iterator*>* iters);

  // Version specific
  std::array<std::vector<SSMetaData*>, NoFDBConfig::level_count> ss_;
  std::array<std::vector<SSMetaData*>, NoFDBConfig::level_count> ss_d_;
  std::pair<uint64_t, uint64_t> ss_deleted_range_;
  // Parent
  NoFDBVersionSet* vset_;
  // Linked list
  NoFDBVersion* next_;
  NoFDBVersion* prev_;
  // Compaction
  double compaction_score_;
  uint8_t compaction_level_;
  // DEBUG
  uint64_t debug_nr_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_VERSION_H
