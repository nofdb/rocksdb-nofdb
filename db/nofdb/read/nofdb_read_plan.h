#ifndef NOFDB_READ_PLAN_H
#define NOFDB_READ_PLAN_H

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/table/nofdb_sstable.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBReadCandidateKind {
  kGlobalIndex,
  kSSTableIndexCache,
  kTableCold,
};

struct NoFDBReadValueLocation {
  std::string internal_key;
  uint64_t value_offset = 0;
  uint32_t value_length = 0;
  uint64_t source_ss_number = std::numeric_limits<uint64_t>::max();
  uint8_t source_level = std::numeric_limits<uint8_t>::max();
  EntryStatus entry_status = EntryStatus::notfound;
  bool has_cached_value = false;
  std::string cached_value;
};

struct NoFDBReadCandidate {
  uint8_t level = 0;
  SSMetaData* meta = nullptr;
  NoFDBReadCandidateKind kind = NoFDBReadCandidateKind::kTableCold;
  NoFDBReadValueLocation value_location;
  bool has_value_location = false;
};

struct NoFDBReadPlan {
  void Clear() {
    candidates.clear();
  }

  std::vector<NoFDBReadCandidate> candidates;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_READ_PLAN_H
