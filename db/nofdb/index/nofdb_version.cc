#include "db/nofdb/index/nofdb_version.h"

#include <algorithm>
#include <atomic>
#include <iostream>

#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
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
      debug_nr_(0) {
  level_range_overlap_.fill(false);
}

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
void NoFDBVersion::Clear() {
  l0_read_order_.clear();
  level_range_overlap_.fill(false);
}

void NoFDBVersion::RebuildReadDerivedState() {
  level_range_overlap_.fill(false);
  l0_read_order_ = ss_[0];
  std::sort(l0_read_order_.begin(), l0_read_order_.end(),
            [](const SSMetaData* a, const SSMetaData* b) {
              if (a->L0.version_no != b->L0.version_no) {
                return a->L0.version_no > b->L0.version_no;
              }
              return a->version_no > b->version_no;
            });
  const Comparator* ucmp = vset_->icmp_.user_comparator();
  for (uint8_t level = 1; level < NoFDBConfig::level_count; ++level) {
    const std::vector<SSMetaData*>& tables = ss_[level];
    for (size_t i = 1; i < tables.size(); ++i) {
      const SSMetaData* prev = tables[i - 1];
      const SSMetaData* cur = tables[i];
      if (prev == nullptr || cur == nullptr) {
        continue;
      }
      if (ucmp->Compare(prev->largest.user_key(), cur->smallest.user_key()) >=
          0) {
        level_range_overlap_[level] = true;
        break;
      }
    }
  }
}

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
                                        NoFDBReadPlan* plan,
                                        NoFDBRecoveryIO* runtime_index_reader) {
  (void)options;
  if (plan == nullptr) {
    return Status::InvalidArgument("NoFDB read plan is null");
  }
  plan->Clear();

  const Comparator* ucmp = vset_->icmp_.user_comparator();
  Slice key = lkey.user_key();
  Slice internal_key = lkey.internal_key();

  auto lookup_table_candidate = [&](SSMetaData* meta, uint8_t level,
                                    NoFDBReadCandidate* out,
                                    bool* matched) -> Status {
    if (matched != nullptr) {
      *matched = false;
    }
    if (out == nullptr) {
      return Status::InvalidArgument("NoFDB read candidate output is null");
    }
    NoFDBReadCandidate candidate;
    candidate.level = level;
    candidate.meta = meta;
    candidate.kind = NoFDBReadCandidateKind::kSSTRuntimeIndex;

    if (meta == nullptr) {
      return Status::Corruption("NoFDB live SST metadata is null");
    }
    std::shared_ptr<SSTableIndexCompressed> runtime_index =
        std::atomic_load_explicit(&meta->runtime_index,
                                  std::memory_order_acquire);
    if (runtime_index == nullptr) {
      if (runtime_index_reader == nullptr) {
        return Status::TryAgain("NoFDB live SST runtime index is not ready");
      }
      Status s = vset_->EnsureRuntimeIndexForMeta(meta, runtime_index_reader);
      if (!s.ok()) {
        return s;
      }
      runtime_index = std::atomic_load_explicit(&meta->runtime_index,
                                                std::memory_order_acquire);
    }
    if (runtime_index == nullptr) {
      return Status::Corruption("NoFDB live SST runtime index rebuild missing");
    }

    IndexValueMap location;
    int judge = runtime_index->LookupValueLocation(internal_key, &location);
    if (judge == NOT_FOUND) {
      return Status::OK();
    }
    if (judge == FIND_VALUE) {
      candidate.value_location.entry_status = EntryStatus::found;
      candidate.value_location.internal_key = location.str_key;
      candidate.value_location.value_offset = location.offset_value;
      candidate.value_location.value_length = location.value_length;
      candidate.value_location.source_ss_number = meta->version_no;
      candidate.value_location.source_level = level;
    } else if (judge == DELETED) {
      candidate.value_location.entry_status = EntryStatus::deleted;
      candidate.value_location.internal_key = location.str_key;
      candidate.value_location.source_ss_number = meta->version_no;
      candidate.value_location.source_level = level;
    } else {
      return Status::Corruption("NoFDB runtime index lookup returned invalid state");
    }
    candidate.has_value_location = true;
    *out = candidate;
    if (matched != nullptr) {
      *matched = true;
    }
    return Status::OK();
  };

  auto table_covers_key = [&](const SSMetaData* meta) -> bool {
    return meta != nullptr &&
           ucmp->Compare(key, meta->smallest.user_key()) >= 0 &&
           ucmp->Compare(key, meta->largest.user_key()) <= 0;
  };

  auto candidate_sequence = [](const NoFDBReadCandidate& candidate,
                               SequenceNumber* sequence) -> bool {
    if (sequence == nullptr || !candidate.has_value_location ||
        candidate.value_location.internal_key.empty()) {
      return false;
    }
    ParsedInternalKey parsed;
    if (!ParseInternalKey(candidate.value_location.internal_key, &parsed,
                          false)
             .ok()) {
      return false;
    }
    *sequence = parsed.sequence;
    return true;
  };

  auto prefer_candidate = [&](const NoFDBReadCandidate& candidate,
                              NoFDBReadCandidate* best,
                              bool* has_best) {
    if (best == nullptr || has_best == nullptr) {
      return;
    }
    if (!*has_best) {
      *best = candidate;
      *has_best = true;
      return;
    }
    SequenceNumber candidate_seq = 0;
    SequenceNumber best_seq = 0;
    const bool candidate_ok = candidate_sequence(candidate, &candidate_seq);
    const bool best_ok = candidate_sequence(*best, &best_seq);
    if ((candidate_ok && !best_ok) ||
        (candidate_ok && best_ok && candidate_seq > best_seq)) {
      *best = candidate;
    }
  };

  auto scan_level_for_best_candidate =
      [&](uint8_t level, NoFDBReadCandidate* best,
          bool* has_best) -> Status {
    if (best == nullptr || has_best == nullptr) {
      return Status::InvalidArgument("NoFDB read candidate fallback state null");
    }
    for (SSMetaData* meta : ss_[level]) {
      if (!table_covers_key(meta)) {
        continue;
      }
      NoFDBReadCandidate candidate;
      bool matched = false;
      Status s = lookup_table_candidate(meta, level, &candidate, &matched);
      if (!s.ok()) {
        return s;
      }
      if (matched) {
        prefer_candidate(candidate, best, has_best);
      }
    }
    return Status::OK();
  };

  auto emit_empty_plan_debug = [&]() {
    static std::atomic<uint32_t> emitted{0};
    const uint32_t current = emitted.fetch_add(1, std::memory_order_relaxed);
    if (current >= 64) {
      return;
    }

    std::cerr << "NoFDB read plan empty detail:"
              << " key=" << key.ToString()
              << " internal_key_size=" << internal_key.size();
    for (uint8_t level = 0; level < NoFDBConfig::level_count; ++level) {
      size_t cover_count = 0;
      size_t index_hit_count = 0;
      size_t index_miss_count = 0;
      size_t null_index_count = 0;
      size_t printed = 0;
      const std::vector<SSMetaData*>& tables =
          (level == 0 && !l0_read_order_.empty()) ? l0_read_order_
                                                   : ss_[level];
      std::cerr << " level" << static_cast<uint32_t>(level)
                << "_files=" << tables.size()
                << "_overlap_flag="
                << (level_range_overlap_[level] ? 1 : 0);
      for (const SSMetaData* meta : tables) {
        if (!table_covers_key(meta)) {
          continue;
        }
        ++cover_count;
        int judge = NOT_FOUND;
        std::shared_ptr<SSTableIndexCompressed> runtime_index =
            meta == nullptr
                ? nullptr
                : std::atomic_load_explicit(&meta->runtime_index,
                                            std::memory_order_acquire);
        if (runtime_index == nullptr) {
          ++null_index_count;
        } else {
          IndexValueMap location;
          judge = runtime_index->LookupValueLocation(internal_key, &location);
          if (judge == NOT_FOUND) {
            ++index_miss_count;
          } else {
            ++index_hit_count;
          }
        }
        if (printed < 4 && meta != nullptr) {
          std::cerr << " cover" << static_cast<uint32_t>(level) << "."
                    << printed
                    << "={ss=" << meta->version_no
                    << ",kv=" << meta->kv_count
                    << ",idx="
                    << (runtime_index != nullptr ? runtime_index->EntryCount()
                                                 : 0)
                    << ",judge=" << judge
                    << ",smallest=" << meta->smallest.user_key().ToString()
                    << ",largest=" << meta->largest.user_key().ToString()
                    << ",lba_start=" << meta->LBAInfo.lba_start_
                    << ",lba_count=" << meta->LBAInfo.lba_count_
                    << "}";
          ++printed;
        }
      }
      std::cerr << " level" << static_cast<uint32_t>(level)
                << "_cover=" << cover_count
                << "_index_hit=" << index_hit_count
                << "_index_miss=" << index_miss_count
                << "_null_index=" << null_index_count;
    }
    std::cerr << std::endl;
  };

  for (SSMetaData* meta : l0_read_order_) {
    if (!table_covers_key(meta)) {
      continue;
    }
    NoFDBReadCandidate candidate;
    bool matched = false;
    Status s = lookup_table_candidate(meta, 0, &candidate, &matched);
    if (!s.ok()) {
      return s;
    }
    if (matched) {
      plan->candidates.push_back(candidate);
      return Status::OK();
    }
  }

  {
    for (uint8_t level = 1; level < NoFDBConfig::level_count; ++level) {
      size_t sstable_nrs = ss_[level].size();
      if (sstable_nrs == 0) continue;

      size_t index = NoFDBSSTableManager::FindSSTableIndexByUserKey(
          vset_->icmp_.user_comparator(), ss_[level], key);
      if (!level_range_overlap_[level]) {
        if (index >= sstable_nrs) {
          NoFDBReadCandidate best_candidate;
          bool has_best_candidate = false;
          Status s = scan_level_for_best_candidate(
              level, &best_candidate, &has_best_candidate);
          if (!s.ok()) {
            return s;
          }
          if (has_best_candidate) {
            plan->candidates.push_back(best_candidate);
            return Status::OK();
          }
          continue;
        }
        SSMetaData* meta = ss_[level][index];
        if (table_covers_key(meta)) {
          NoFDBReadCandidate candidate;
          bool matched = false;
          Status s = lookup_table_candidate(meta, level, &candidate, &matched);
          if (!s.ok()) {
            return s;
          }
          if (matched) {
            plan->candidates.push_back(candidate);
            return Status::OK();
          }
        }
        // The fast path above assumes that this level is strictly ordered and
        // non-overlapping. Compaction metadata can transiently violate that
        // assumption, so a fast-path miss must fall back to an exhaustive range
        // scan before reporting NotFound.
        NoFDBReadCandidate best_candidate;
        bool has_best_candidate = false;
        Status s = scan_level_for_best_candidate(
            level, &best_candidate, &has_best_candidate);
        if (!s.ok()) {
          return s;
        }
        if (has_best_candidate) {
          plan->candidates.push_back(best_candidate);
          return Status::OK();
        }
        continue;
      }

      NoFDBReadCandidate best_candidate;
      bool has_best_candidate = false;
      Status s = scan_level_for_best_candidate(
          level, &best_candidate, &has_best_candidate);
      if (!s.ok()) {
        return s;
      }
      if (has_best_candidate) {
        plan->candidates.push_back(best_candidate);
        return Status::OK();
      }
    }
  }

  if (plan->candidates.empty()) {
    emit_empty_plan_debug();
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
