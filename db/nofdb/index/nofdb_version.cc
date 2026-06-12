#include "db/nofdb/index/nofdb_version.h"

#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/table/iterators/merging_iterator.h"
#include "db/nofdb/table/iterators/sstable_ln_iterator.h"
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

// TODO: Remove?
void NoFDBVersion::Clear() {}

Status NoFDBVersion::Get(const ReadOptions& options, const LookupKey& lkey,
                         std::string* value) {
  Status call_status;
  EntryStatus entry_status;
  const Comparator* ucmp = vset_->icmp_.user_comparator();
  NoFDBSSTableManager* sst_mgr = vset_->sstable_manager_;
  sst_mgr->Ref();
  Slice key = lkey.user_key();
  Slice internal_key = lkey.internal_key();
  if(NoFDBConfig::use_global_index_cache){
    call_status = vset_->_global_index_cache->Get(internal_key, value, &entry_status);
    if(call_status.ok()){
      if(entry_status == EntryStatus::notfound){
      }else{
        sst_mgr->Unref();
        return entry_status == EntryStatus::found ? call_status : Status::NotFound("Entry deleted");
      }
    }
  }else if(NoFDBConfig::use_flatmap_cache){
    call_status = vset_->_flatmap_cache->Get(internal_key, value, &entry_status);
    if(call_status.ok()){
      if(entry_status == EntryStatus::notfound){
      }else{
        sst_mgr->Unref();
        return entry_status == EntryStatus::found ? call_status : Status::NotFound("Entry deleted");
      }
    }
  }

  // Look in L0
  {
    // For some reason SSTables are not always sorted correctly.
    // Solve by finding all SSTables in range and then sorting them on recency.
    // TODO: ensure it is already in order elsewhere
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
      // Look for entry in sorted entries
      for (uint32_t i = 0; i < tmp.size(); i++) {
        // Look for value in L0 SSTable (table will get cached)
        if(NoFDBConfig::use_index_cache){
          call_status = vset_->_index_cache->Get(options, *tmp[i], 0, internal_key, value, &entry_status);
        }else{
          call_status = vset_->table_cache_->Get(options, *tmp[i], 0, internal_key, value, &entry_status);
        }
        if (call_status.ok()) {
          // Not in this SSTable, move on
          if (entry_status == EntryStatus::notfound) {
            continue;
          }
          // Entry found, clean and return
          sst_mgr->Unref();
          return entry_status == EntryStatus::found
                     ? call_status
                     : Status::NotFound("Entry deleted");
        }
      }
    }
  }

  // Look in LN
  {
    for (uint8_t level = 1; level < NoFDBConfig::level_count; ++level) {
      size_t sstable_nrs = ss_[level].size();
      // level is empty
      if (sstable_nrs == 0) continue;

      // In LN only ONE table can overlap for each level, find this table
      uint32_t index = NoFDBSSTableManager::FindSSTableIndex(
          vset_->icmp_.user_comparator(), ss_[level], internal_key);
      // No SSTable in range
      if (index >= sstable_nrs) {
        continue;
      }

      // Look if entry is in this SSTable (table will get cached)
      const SSMetaData& m = *ss_[level][index];
      if (ucmp->Compare(key, m.smallest.user_key()) >= 0 &&
          ucmp->Compare(key, m.largest.user_key()) <= 0) {
        if(NoFDBConfig::use_index_cache){
          call_status = vset_->_index_cache->Get(options, m, level, internal_key, value, &entry_status);
        }else{
          call_status = vset_->table_cache_->Get(options, m, level, internal_key, value, &entry_status);
        }
        if (call_status.ok()) {
          // Key is not in this SSTable, move on
          if (entry_status == EntryStatus::notfound) {
            continue;
          }
          // Entry found, clean and return
          sst_mgr->Unref();
          return entry_status == EntryStatus::found
                     ? call_status
                     : Status::NotFound("Entry deleted");
        }
      }
    }
  }

  // Entry has not been found
  sst_mgr->Unref();
  return Status::NotFound("No matching table");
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

  if (NoFDBConfig::use_global_index_cache &&
      vset_->_global_index_cache != nullptr) {
    NoFDBReadCandidate candidate;
    candidate.kind = NoFDBReadCandidateKind::kGlobalIndex;
    int judge =
        vset_->_global_index_cache->LookupValueLocation(internal_key,
                                                        &candidate.value_location);
    if (judge == GLOBAL_FIND_VALUE || judge == GLOBAL_DELETED) {
      candidate.has_value_location = true;
      plan->candidates.push_back(candidate);
      return Status::OK();
    }
  } else if (NoFDBConfig::use_flatmap_cache &&
             vset_->_flatmap_cache != nullptr) {
    NoFDBReadCandidate candidate;
    candidate.kind = NoFDBReadCandidateKind::kFlatMap;
    int judge =
        vset_->_flatmap_cache->LookupValueLocation(internal_key,
                                                   &candidate.value_location);
    if (judge == FLATMAP_FIND_VALUE || judge == FLATMAP_DELETED) {
      candidate.has_value_location = true;
      plan->candidates.push_back(candidate);
      return Status::OK();
    }
  }

  auto add_table_candidate = [&](SSMetaData* meta,
                                 uint8_t level) -> Status {
    bool cache_hit = false;
    NoFDBReadCandidate candidate;
    candidate.level = level;
    candidate.meta = meta;

    if (NoFDBConfig::use_index_cache && vset_->_index_cache != nullptr) {
      candidate.kind = NoFDBReadCandidateKind::kIndexCache;
      Status s = vset_->_index_cache->LookupIfPresent(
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
    } else if (vset_->table_cache_ != nullptr) {
      candidate.kind = NoFDBReadCandidateKind::kTableCache;
      Status s = vset_->table_cache_->LookupIfPresent(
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

Iterator* NoFDBVersion::GetLNIterator(void* arg, const Slice& file_value,
                                      const Comparator* cmp) {
  return reinterpret_cast<NoFDBSSTableManager*>(arg)->GetLNIterator(file_value,
                                                                    cmp);
}

void NoFDBVersion::GetIterator(const ReadOptions& options, std::vector<Iterator*>& sst_iters, const LookupKey& lkey){
  Status call_status;
  EntryStatus entry_status;
  const Comparator* ucmp = vset_->icmp_.user_comparator();
  NoFDBSSTableManager* sst_mgr = vset_->sstable_manager_;
  sst_mgr->Ref();
  Slice key = lkey.user_key();
  Slice internal_key = lkey.internal_key();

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
      for (uint32_t i = 0; i < tmp.size(); i++) {
        Iterator* it = vset_->table_cache_->NewIterator(options, *tmp[i], 0, nullptr);
        sst_iters.push_back(it);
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

      const SSMetaData& m = *ss_[level][index];
      if (ucmp->Compare(key, m.smallest.user_key()) >= 0 && ucmp->Compare(key, m.largest.user_key()) <= 0){
        Iterator* it = vset_->table_cache_->NewIterator(options, m, level, nullptr);
        sst_iters.push_back(it);
      }
    }
  }

  sst_mgr->Unref();
  }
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

// FIXME: Do not use this function! It is broken and will not be maintained
/*
void NoFDBVersion::AddIterators(const ReadOptions& options,
                                std::vector<Iterator*>* iters) {
  // Merge all level zero files together since they may overlap
  for (size_t i = 0; i < ss_[0].size(); i++) {
    iters->push_back(vset_->sstable_manager_->NewIterator(
        0, *ss_[0][i], vset_->icmp_.user_comparator()));
  }

  // For levels > 0, we can use a concatenating iterator that sequentially
  // walks through the non-overlapping files in the level, opening them
  // lazily.
  for (int level = 1; level < NoFDBConfig::level_count; level++) {
    if (!ss_[level].empty()) {
      iters->push_back(
          new LNIterator(new LNIndexIterator(vset_->icmp_.user_comparator(),
                                            &ss_[level], level),
                         &GetLNIterator, vset_->sstable_manager_,
                         vset_->icmp_.user_comparator(), nullptr));
    }
  }
}
*/

}  // namespace ROCKSDB_NAMESPACE
