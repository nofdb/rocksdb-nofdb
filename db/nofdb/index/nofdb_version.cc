#include "db/nofdb/index/nofdb_version.h"

#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "nofdb_version.h"

namespace ROCKSDB_NAMESPACE {

NoFDBVersion::NoFDBVersion() { Clear(); }

NoFDBVersion::NoFDBVersion(NoFDBVersionSet* vset)
    : vset_(vset),
      next_(this),
      prev_(this),
      compaction_score_(-1),
      compaction_level_(NoFDBConfig::level_count + 1),
      debug_nr_(0) {}

NoFDBVersion::~NoFDBVersion() {
  assert(Getref() == 0);
  // Remove from linked list
  prev_->next_ = next_;
  next_->prev_ = prev_;
  // Drop all refs
  for (uint8_t level = 0; level < NoFDBConfig::level_count; level++) {
    for (size_t i = 0; i < ss_[level].size(); i++) {
      SSMetaData* m = ss_[level][i];
      assert(m->refs > 0);
      m->refs--;
      if (m->refs <= 0) {
        delete m;
      }
    }
  }
  NOFDB_LOG_DEBUG("DEBUG: Removed version structure %lu\n", debug_nr_);
}

// Empty lifecycle hook kept for the VersionSet API.
void NoFDBVersion::Clear() {}

bool NoFDBVersion::IsSSTableLive(uint8_t level, uint64_t ss_number) const {
  if (level >= NoFDBConfig::level_count) {
    return false;
  }
  for (const SSMetaData* meta : ss_[level]) {
    if (meta != nullptr && meta->version_no == ss_number) {
      return true;
    }
  }
  return false;
}

Status NoFDBVersion::BuildPointReadPlan(const ReadOptions& options,
                                        const LookupKey& lkey,
                                        NoFDBReadPlan* plan) {
  (void)options;
  if (plan == nullptr) {
    return Status::InvalidArgument("NoFDB read plan is null");
  }
  plan->Clear();

  EntryStatus entry_status = EntryStatus::notfound;
  const Comparator* ucmp = vset_->icmp_.user_comparator();
  Slice key = lkey.user_key();
  Slice internal_key = lkey.internal_key();

  if (vset_->_index_cache != nullptr) {
    NoFDBReadCandidate candidate;
    candidate.kind = NoFDBReadCandidateKind::kGlobalIndex;
    int judge =
        vset_->_index_cache->LookupValueLocation(internal_key,
                                                 &candidate.value_location);
    if (judge == INDEX_CACHE_FIND_VALUE || judge == INDEX_CACHE_DELETED) {
      if (IsSSTableLive(candidate.value_location.source_level,
                        candidate.value_location.source_ss_number)) {
        candidate.has_value_location = true;
        plan->candidates.push_back(candidate);
        return Status::OK();
      }
      vset_->_index_cache->InvalidateSource(
          candidate.value_location.source_ss_number);
    }
  }

  auto add_table_candidate = [&](SSMetaData* meta,
                                 uint8_t level) -> Status {
    bool cache_hit = false;
    NoFDBReadCandidate candidate;
    candidate.level = level;
    candidate.meta = meta;

    if (vset_->_sstable_index_cache != nullptr) {
      candidate.kind = NoFDBReadCandidateKind::kSSTableIndexCache;
      Status s = vset_->_sstable_index_cache->LookupIfPresent(
          *meta, level, internal_key, &candidate.value_location,
          &entry_status, &cache_hit);
      if (!s.ok()) {
        return s;
      }
      if (cache_hit) {
        if (entry_status == EntryStatus::notfound) {
          return Status::OK();
        }
        candidate.has_value_location = true;
        plan->candidates.push_back(candidate);
        return Status::OK();
      }
    }

    candidate.kind = NoFDBReadCandidateKind::kTableCold;
    candidate.has_value_location = false;
    plan->candidates.push_back(candidate);
    return Status::OK();
  };

  {
    std::vector<SSMetaData*> tmp;
    tmp.reserve(ss_[0].size());
    for (size_t i = ss_[0].size(); i != 0; --i) {
      SSMetaData* z = ss_[0][i - 1];
      if (ucmp->Compare(key, z->smallest.user_key()) >= 0 &&
          ucmp->Compare(key, z->largest.user_key()) <= 0) {
        tmp.push_back(z);
      }
    }
    if (!tmp.empty()) {
      std::sort(tmp.begin(), tmp.end(),
                [](SSMetaData* a, SSMetaData* b) {
                  if (a->L0.version_no > b->L0.version_no) {
                    return true;
                  } else if (a->L0.version_no < b->L0.version_no) {
                    return false;
                  } else {
                    return a->version_no > b->version_no;
                  }
                });
      for (SSMetaData* meta : tmp) {
        Status s = add_table_candidate(meta, 0);
        if (!s.ok()) {
          return s;
        }
      }
    }
  }

  {
    for (uint8_t level = 1; level < NoFDBConfig::level_count; ++level) {
      size_t sstable_nrs = ss_[level].size();
      if (sstable_nrs == 0) continue;

      uint32_t index = NoFDBSSTableManager::FindSSTableIndex(
          vset_->icmp_.user_comparator(), ss_[level], internal_key);
      if (index >= sstable_nrs) {
        continue;
      }

      SSMetaData* meta = ss_[level][index];
      if (ucmp->Compare(key, meta->smallest.user_key()) >= 0 &&
          ucmp->Compare(key, meta->largest.user_key()) <= 0) {
        Status s = add_table_candidate(meta, level);
        if (!s.ok()) {
          return s;
        }
      }
    }
  }

  return Status::OK();
}


void NoFDBVersion::GetOverlappingInputs(uint8_t level, const InternalKey* begin,
                                        const InternalKey* end,
                                        std::vector<SSMetaData*>* inputs) {
  assert(level >= 0);
  assert(level < NoFDBConfig::level_count);
  inputs->clear();
  Slice user_begin, user_end;
  if (begin != nullptr) {
    user_begin = begin->user_key();
  }
  if (end != nullptr) {
    user_end = end->user_key();
  }
  const Comparator* user_cmp = vset_->icmp_.user_comparator();
  for (size_t i = 0; i < ss_[level].size();) {
    SSMetaData* m = ss_[level][i++];
    const Slice sstable_start = m->smallest.user_key();
    const Slice sstable_limit = m->largest.user_key();
    if (begin != nullptr && user_cmp->Compare(sstable_limit, user_begin) < 0) {
      // "m" is completely before specified range; skip it
    } else if (end != nullptr &&
               user_cmp->Compare(sstable_start, user_end) > 0) {
      // "m" is completely after specified range; skip it
    } else {
      inputs->push_back(m);
      if (level == 0) {
        // Level-0 files may overlap each other.  So check if the newly
        // added file has expanded the range.  If so, restart search.
        if (begin != nullptr &&
            user_cmp->Compare(sstable_start, user_begin) < 0) {
          user_begin = sstable_start;
          inputs->clear();
          i = 0;
        } else if (end != nullptr &&
                   user_cmp->Compare(sstable_limit, user_end) > 0) {
          user_end = sstable_limit;
          inputs->clear();
          i = 0;
        }
      }
    }
  }
}


}  // namespace ROCKSDB_NAMESPACE
