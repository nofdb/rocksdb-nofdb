#include "db/nofdb/index/nofdb_version_set.h"

#include "db/nofdb/index/nofdb_compaction.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/table/iterators/merging_iterator.h"
#include "db/nofdb/table/iterators/sstable_ln_iterator.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "port/port.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
NoFDBVersionSet::NoFDBVersionSet(const InternalKeyComparator& icmp,
                                 NoFDBSSTableManager* sst_mgr,
                                 NoFDBManifest* manifest,
                                 const uint64_t lba_size, 
                                 NoFDBTableCache* table_cache, Env* env, NoFDBIndexCache* index_cache, NoFDBGlobalIndexCache* global_index_cache, NoFDBFlatMapCache* flatmap_cache)
    : dummy_versions_(this),
      current_(nullptr),
      icmp_(icmp),
      sstable_manager_(sst_mgr),
      manifest_(manifest),
      lba_size_(lba_size),
      last_sequence_(0),
      ss_number_(0),
      logged_(false),
      table_cache_(table_cache),
      env_(env),
      _index_cache(index_cache),
      _global_index_cache(global_index_cache),
      _flatmap_cache(flatmap_cache){
  AppendVersion(new NoFDBVersion(this));
};

NoFDBVersionSet::~NoFDBVersionSet() {
  current_->Unref();
  assert(dummy_versions_.next_ == &dummy_versions_);
}

void NoFDBVersionSet::AppendVersion(NoFDBVersion* v) {
  assert(v->Getref() == 0);
  assert(v != current_);
  if (current_ != nullptr) {
    current_->Unref();
  }
  current_ = v;
  v->Ref();

  // Append to linked list
  v->prev_ = dummy_versions_.prev_;
  v->next_ = &dummy_versions_;
  v->prev_->next_ = v;
  v->next_->prev_ = v;
  // TODO: Add some define around, this should not be in prod.
  static uint64_t debug_number = 0;
  debug_number++;
  v->debug_nr_ = debug_number;
  NOFDB_LOG_DEBUG("DEBUG: added version %lu \n", debug_number);
}

void NoFDBVersionSet::GetLiveZones(const uint8_t level,
                                   std::set<uint64_t>& live) {
  for (NoFDBVersion* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    v->Ref();
    const std::vector<SSMetaData*>& metas = v->ss_[level];
    for (auto& meta : metas) {
      live.insert(meta->version_no);
    }
    v->Unref();
  }
}

// TODO: Do we still use this?
void NoFDBVersionSet::GetSaveDeleteRange(const uint8_t level,
                                         std::pair<uint64_t, uint64_t>* range) {
  *range = std::make_pair<uint64_t, uint64_t>(0, 0);
  bool first = true;
  for (NoFDBVersion* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    // There can be a couple of cases:
    //  1. The version does not have a deleted range (0,0). skip
    //  2. The version starts at a different range than current_. Immediately
    //  return, we can not delete. This happens when a reader uses an old
    //  version.
    //  3. The version has a smaller range. Pick this one as we can only delete
    //  the smallest range.
    if (current_->ss_deleted_range_.first != v->ss_deleted_range_.first &&
        v->ss_deleted_range_.first != 0) {
      *range = std::make_pair<uint64_t, uint64_t>(0, 0);
      return;
    }
    if (first || v->ss_deleted_range_.second < range->second) {
      *range = v->ss_deleted_range_;
      first = false;
    }
  }
}

Status NoFDBVersionSet::ReclaimStaleSSTablesL0(port::Mutex* mutex_,
                                               port::CondVar* cond, SpinLock* lock_imm_and_version_ref) {
  Status s = Status::OK();
  NoFDBVersionEdit edit;

  // Reclaim L0
  // Get all of the files that can be deleted as no reader uses it.
  std::set<uint64_t> live_zones;
  lock_imm_and_version_ref->lock();
  GetLiveZones(0, live_zones);
  lock_imm_and_version_ref->unlock();
  std::vector<SSMetaData*> new_deleted_ss_l0;
  std::vector<SSMetaData*> tmp;
  for (size_t j = 0; j < current_->ss_d_[0].size(); j++) {
    SSMetaData* todelete = current_->ss_d_[0][j];
    if (live_zones.count(todelete->version_no) == 0) {
      tmp.push_back(todelete);
    } else {
      new_deleted_ss_l0.push_back(todelete);
    }
  }
  // Sort on circular log order
  NOFDB_LOG_DEBUG("DEBUG: Reclaim SSTablesL0: all sstable need to be delete %lu, Safe to delete %lu \n",
                  current_->ss_d_[0].size(), tmp.size());
  if (!tmp.empty()) {
    // in_range = 0;
    std::sort(tmp.begin(), tmp.end(), [](SSMetaData* a, SSMetaData* b) {
      return a->version_no < b->version_no;
    });
    // safe, but ONLY because L0 thread is the only one adding and deleting from
    // L0.
    //mutex_->Unlock();
    s = sstable_manager_->DeleteL0Table(tmp, new_deleted_ss_l0);
    if(NoFDBConfig::use_index_cache){
      for(auto& meta: tmp){
        this->RemoveIndexCacheBySSNumber(meta->version_no);
      }
    }
    //mutex_->Lock();
    current_->ss_d_[0].clear();
    current_->ss_d_[0] = new_deleted_ss_l0;

    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: SSTable L0 reclaiming: Failed reclaiming L0\n");
      return s;
    }
  }
  s = LogAndApply(&edit, lock_imm_and_version_ref);
  return s;
}

Status NoFDBVersionSet::ReclaimStaleSSTablesLN(port::Mutex* mutex_,
                                               port::CondVar* cond, SpinLock* lock_imm_and_version_ref) {
  Status s = Status::OK();
  NoFDBVersionEdit edit;
  lock_imm_and_version_ref->lock();
  for (uint8_t i = 1; i < NoFDBConfig::level_count; i++) {
    std::set<uint64_t> live_zones;
    std::vector<SSMetaData*> new_deleted;
    std::vector<SSMetaData*> to_delete;
    GetLiveZones(i, live_zones);
    for (size_t j = 0; j < current_->ss_d_[i].size(); j++) {
      SSMetaData* todelete = current_->ss_d_[i][j];
      if (live_zones.count(todelete->version_no) != 0) {
        new_deleted.push_back(todelete);
      } else {
        to_delete.push_back(todelete);
      }
    }
    // safe, but ONLY because LN thread is the only one adding and deleting from
    // LN.
    //mutex_->Unlock();
    NOFDB_LOG_DEBUG("DEBUG: Reclaim SSTablesL0: all sstable need to be delete %lu, Safe to delete %lu \n",
      current_->ss_d_[i].size(), to_delete.size());
    for (auto del : to_delete) {
      NOFDB_LOG_INFO("todelete->version_no: %lu level: %lu\n", del->level, i);
      s = sstable_manager_->DeleteLNTable(i, *del);
      if(NoFDBConfig::use_index_cache){
        this->RemoveIndexCacheBySSNumber(del->version_no);
      }
      if (!s.ok()) {
        NOFDB_LOG_ERROR("ERROR: SSTable LN reclaimng: Failed reclaiming LN\n");
        return s;
      }
    }
    //mutex_->Lock();
    current_->ss_d_[i] = new_deleted;
  }
  lock_imm_and_version_ref->unlock();
  s = LogAndApply(&edit, lock_imm_and_version_ref);
  return s;
}

Status NoFDBVersionSet::WriteSnapshot(std::string* snapshot_dst,
                                      NoFDBVersion* version) {
  NoFDBVersionEdit edit;
  edit.SetComparatorName(icmp_.user_comparator()->Name());
  // compaction stuff
  for (uint8_t level = 0; level < NoFDBConfig::level_count; level++) {
    const std::vector<SSMetaData*>& ss = version->ss_[level];
    for (size_t i = 0; i < ss.size(); i++) {
      const SSMetaData& m = *ss[i];
      edit.AddSSDefinition(level, m);
    }
    std::string& compact_ptr = compact_pointer_[level];
    InternalKey ikey;
    ikey.DecodeFrom(compact_ptr);
    edit.SetCompactPointer(level, ikey);
  }
  // Deleted range
  edit.AddDeletedRange(version->ss_deleted_range_);
  // Deleted zones
  for (uint8_t level = 0; level < NoFDBConfig::level_count; level++) {
    for (auto del : version->ss_d_[level]) {
      edit.AddDeletedSSTable(level, *del);
    }
  }
  // Fragmented logs
  std::string data = sstable_manager_->GetRecoveryData();
  Slice sdata = Slice(data.data(), data.size());
  NOFDB_LOG_INFO("WriteSnapshot fragmented_data: %s\n", sdata.ToString().data());
  edit.AddFragmentedData(sdata);

  edit.SetLastSequence(LastSequence());
  edit.EncodeTo(snapshot_dst);
  return Status::OK();
}

Status NoFDBVersionSet::LogAndApply(NoFDBVersionEdit* edit, SpinLock* lock_imm_and_version_ref) {
  NOFDB_LOG_INFO("LogAndApply start\n");
  Status s = Status::OK();
  // TODO: sanity checking...
  edit->SetLastSequence(LastSequence());

  // TODO: improve... this is horrendous
  NoFDBVersion* v = new NoFDBVersion(this);
  {
    Builder builder(this, current_);
    builder.Apply(edit);
    if(lock_imm_and_version_ref == nullptr){
      builder.SaveTo(v);
    }else{
      lock_imm_and_version_ref->lock();
      builder.SaveTo(v);
      lock_imm_and_version_ref->unlock();
    }
  }
  NOFDB_LOG_INFO("LogAndApply CommitVersion start\n");
  s = CommitVersion(v, sstable_manager_);
  NOFDB_LOG_INFO("LogAndApply CommitVersion end\n");
  // Installing?
  if (s.ok()) {
    if(lock_imm_and_version_ref == nullptr){
      AppendVersion(v);//recover时不需要锁
    }else{
      NOFDB_LOG_INFO("CompactMemtable wati for _lock_imm_and_version_ref\n");
      lock_imm_and_version_ref->lock();
      AppendVersion(v);
      lock_imm_and_version_ref->unlock();
    }
  }
  RecalculateScore();
  NOFDB_LOG_INFO("LogAndApply end\n");
  return s;
}

// TRACE: Compaction
void NoFDBVersionSet::RecalculateScore() {
  NoFDBVersion* v = current_;
  uint8_t best_level = NoFDBConfig::level_count + 1;
  double best_score = -1;
  double score = 0;
  // TODO: This is probably a design flaw. This is uninformed and might cause
  // all sorts of holes and early compactions.
  for (size_t i = 1; i < NoFDBConfig::level_count - 1; i++) {
    if (static_cast<double>(sstable_manager_->GetBytesInLevel(current_->ss_[i])) >
        NoFDBConfig::ss_compact_treshold[i] * NoFDBConfig::ss_compact_treshold_force[i]) {
      score = (static_cast<double>(sstable_manager_->GetBytesInLevel(current_->ss_[i])) /
           NoFDBConfig::ss_compact_treshold[i]) * NoFDBConfig::ss_compact_modifier[i];
    } else {
      score = 0;
    }
    if (score > best_score) {
      best_score = score;
      best_level = i;
    }
  }
  v->compaction_level_ = best_level;
  v->compaction_score_ = best_score;
}

Status NoFDBVersionSet::CommitVersion(NoFDBVersion* v,
                                      NoFDBSSTableManager* man) {
  NOFDB_LOG_INFO("CommitVersion start\n");
  Status s;
  // Setup version (for now CoW)
  std::string version_body;
  s = WriteSnapshot(&version_body, v);
  std::string version_data;
  PutVarint32(&version_data, static_cast<uint32_t>(NoFDBCommitTag::kEdit));
  PutLengthPrefixedSlice(&version_data, version_body);
  // Padding
  std::string closer;
  PutVarint32(&closer, static_cast<uint32_t>(NoFDBCommitTag::kClosing));
  // Write
  Slice result = version_data.append(closer);
  uint64_t current_lba;
  NOFDB_LOG_INFO("CommitVersion NewManifest start, manifest_size: %lu\n", result.size());
  s = manifest_->NewManifest(result);
  NOFDB_LOG_INFO("CommitVersion NewManifest end\n");
  if (s.ok()) {
    NOFDB_LOG_INFO("CommitVersion SetCurrent start\n");
    s = manifest_->SetCurrent();
    NOFDB_LOG_INFO("CommitVersion SetCurrent end\n");
  } else {
    NOFDB_LOG_ERROR("ERROR: Version set commit: Failed setting manifest\n");
  }
  NOFDB_LOG_INFO("CommitVersion end\n");
  return s;
}

// Stores the minimal range that covers all entries in inputs in
// *smallest, *largest.
// REQUIRES: inputs is not empty
void NoFDBVersionSet::GetRange(const std::vector<SSMetaData*>& inputs,
                               InternalKey* smallest, InternalKey* largest) {
  assert(!inputs.empty());
  smallest->Clear();
  largest->Clear();
  for (size_t i = 0; i < inputs.size(); i++) {
    SSMetaData* m = inputs[i];
    if (i == 0) {
      *smallest = m->smallest;
      *largest = m->largest;
    } else {
      if (icmp_.Compare(m->smallest, *smallest) < 0) {
        *smallest = m->smallest;
      }
      if (icmp_.Compare(m->largest, *largest) > 0) {
        *largest = m->largest;
      }
    }
  }
}

void NoFDBVersionSet::GetRange2(const std::vector<SSMetaData*>& inputs1,
                                const std::vector<SSMetaData*>& inputs2,
                                InternalKey* smallest, InternalKey* largest) {
  std::vector<SSMetaData*> all = inputs1;
  all.insert(all.end(), inputs2.begin(), inputs2.end());
  GetRange(all, smallest, largest);
}

// Finds the largest key in a vector of files. Returns true if files is not
// empty.
bool FindLargestKey(const InternalKeyComparator& icmp,
                    const std::vector<SSMetaData*>& ss,
                    InternalKey* largest_key) {
  if (ss.empty()) {
    return false;
  }
  *largest_key = ss[0]->largest;
  for (size_t i = 1; i < ss.size(); ++i) {
    SSMetaData* m = ss[i];
    if (icmp.Compare(m->largest, *largest_key) > 0) {
      *largest_key = m->largest;
    }
  }
  return true;
}

// Finds minimum file b2=(l2, u2) in level file for which l2 > u1 and
// user_key(l2) = user_key(u1)
SSMetaData* FindSmallestBoundarySS(
    const InternalKeyComparator& icmp,
    const std::vector<SSMetaData*>& level_ss,
    const InternalKey& largest_key) {
  const Comparator* user_cmp = icmp.user_comparator();
  SSMetaData* smallest_boundary_ss = nullptr;
  for (size_t i = 0; i < level_ss.size(); ++i) {
    SSMetaData* m = level_ss[i];
    if (icmp.Compare(m->smallest, largest_key) > 0 &&
        user_cmp->Compare(m->smallest.user_key(), largest_key.user_key()) ==
            0) {
      if (smallest_boundary_ss == nullptr ||
          icmp.Compare(m->smallest, smallest_boundary_ss->smallest) < 0) {
        smallest_boundary_ss = m;
      }
    }
  }
  return smallest_boundary_ss;
}

void AddBoundaryInputs(const InternalKeyComparator& icmp,
                       const std::vector<SSMetaData*>& level_ss,
                       std::vector<SSMetaData*>* compaction_ss) {
  InternalKey largest_key;

  // Quick return if compaction_files is empty.
  if (!FindLargestKey(icmp, *compaction_ss, &largest_key)) {
    return;
  }

  bool continue_searching = true;
  while (continue_searching) {
    SSMetaData* smallest_boundary_ss =
        FindSmallestBoundarySS(icmp, level_ss, largest_key);

    // If a boundary file was found advance largest_key, otherwise we're done.
    if (smallest_boundary_ss != NULL) {
      compaction_ss->push_back(smallest_boundary_ss);
      largest_key = smallest_boundary_ss->largest;
    } else {
      continue_searching = false;
    }
  }
}

// FIXME: Left here uncommented because it is not used yet (see
// setupotherinputs) static int64_t TotalLbas(const
// std::vector<SSMetaData*>& ss) {
//   int64_t sum = 0;
//   for (size_t i = 0; i < ss.size(); i++) {
//     sum += ss[i]->lba_count;
//   }
//   return sum;
// }

// static int64_t ExpandedCompactionLbaSizeLimit(uint64_t lba_size) {
//   return 25 * (((NoFDBConfig::max_bytes_sstable_ln + lba_size - 1) /
//   lba_size) *
//                lba_size);
// }

// TRACE: Compaction get second level
void NoFDBVersionSet::SetupOtherInputs(NoFDBCompaction* c, uint64_t max_lba_c) {
  const uint8_t level = c->first_level_;
  InternalKey smallest, largest;

  AddBoundaryInputs(icmp_, current_->ss_[level], &c->targets_[0]);
  GetRange(c->targets_[0], &smallest, &largest);

  // TRACE: Compaction get second level
  current_->GetOverlappingInputs(level + 1, &smallest, &largest,
                                 &c->targets_[1]);
  AddBoundaryInputs(icmp_, current_->ss_[level + 1], &c->targets_[1]);

  // Get entire range covered by compaction
  InternalKey all_start, all_limit;
  GetRange2(c->targets_[0], c->targets_[1], &all_start, &all_limit);

  // FIXME: uncomment at some point and try to debug, there is one (or more)
  // bug(s) in it. See if we can grow the number of inputs in "level" without
  // changing the number of "level+1" files we pick up.
  // if (!c->targets_[1].empty()) {
  //   std::vector<SSMetaData*> expanded0;
  //   current_->GetOverlappingInputs(level, &all_start, &all_limit,
  //   &expanded0); AddBoundaryInputs(icmp_, current_->ss_[level], &expanded0);
  //   const int64_t inputs0_size = TotalLbas(c->targets_[0]);
  //   const int64_t inputs1_size = TotalLbas(c->targets_[1]);
  //   const int64_t expanded0_size = TotalLbas(expanded0);
  //   printf("EX %lu %lu %lu %lu %lu\n", expanded0.size(),
  //   c->targets_[0].size(),
  //          inputs1_size, expanded0_size,
  //          ExpandedCompactionLbaSizeLimit(lba_size_));
  //   if (expanded0.size() > c->targets_[0].size() &&
  //       inputs1_size + expanded0_size <
  //           ExpandedCompactionLbaSizeLimit(lba_size_)) {
  //     InternalKey new_start, new_limit;
  //     GetRange(expanded0, &new_start, &new_limit);
  //     std::vector<SSMetaData*> expanded1;
  //     current_->GetOverlappingInputs(level + 1, &new_start, &new_limit,
  //                                    &expanded1);
  //     AddBoundaryInputs(icmp_, current_->ss_[level + 1], &expanded1);
  //     if (expanded1.size() == c->targets_[1].size()) {
  //       smallest = new_start;
  //       largest = new_limit;
  //       c->targets_[0] = expanded0;
  //       c->targets_[1] = expanded1;
  //       GetRange2(c->targets_[0], c->targets_[1], &all_start, &all_limit);
  //     }
  //   }
  // }

  if (level + 2 < NoFDBConfig::level_count) {
    current_->GetOverlappingInputs(level + 2, &all_start, &all_limit,
                                   &c->grandparents_);
  }

  compact_pointer_[level] = largest.Encode().ToString();
  c->edit_.SetCompactPointer(level, largest);
}

bool NoFDBVersionSet::OnlyNeedDeletes(uint8_t level) {
  //bool only_need = current_->ss_[level].size() == 0 || (level > 0 && sstable_manager_->GetFractionFilled(level) > 0.85);
  bool only_need = current_->ss_[level].size() == 0;
  if (only_need) {
    NOFDB_LOG_DEBUG("ONLY %u %lu %lu \n", level, current_->ss_[level].size(),
                    current_->ss_d_[level].size());
  }
  return only_need;
}

// TRACE: Compaction
NoFDBCompaction* NoFDBVersionSet::PickCompaction(uint8_t level, const std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num>& meta_compations, int number) {
  NoFDBCompaction* c;

  c = new NoFDBCompaction(this, level, env_);
  c->busy_ = false;

  uint64_t max_lba_c = sstable_manager_->SpaceRemainingLN(level + 1);
  max_lba_c = max_lba_c > NoFDBConfig::max_lbas_compaction_l0
                  ? NoFDBConfig::max_lbas_compaction_l0
                  : max_lba_c;

  uint64_t L0index;
  if (level == 0) {
    size_t l0_log_prio = 0;
    uint64_t space_rem = sstable_manager_->SpaceRemainingL0(l0_log_prio);
    for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) {
      if (sstable_manager_->SpaceRemainingL0(i) < space_rem) {
        l0_log_prio = i;
        space_rem = sstable_manager_->SpaceRemainingL0(i);
      }
    }
    uint64_t number = 0;
    uint64_t index = 0;
    bool number_picked = false;
    for (size_t i = 0; i < current_->ss_[level].size(); i++) {
      SSMetaData* m = current_->ss_[level][i];
      if (m->L0.parallel_no == l0_log_prio &&
          (m->version_no < number || !number_picked)) {
        number = m->version_no;
        index = i;
        number_picked = true;
      }
    }
    if (!number_picked) {
      for (size_t i = 0; i < current_->ss_[level].size(); i++) {
        SSMetaData* m = current_->ss_[level][i];
        if (m->L0.parallel_no != l0_log_prio &&
            (m->version_no < number || !number_picked)) {
          number = m->version_no;
          index = i;
          number_picked = true;
        }
      }
    }
    if (!number_picked) {
      NOFDB_LOG_ERROR("ERROR: Pick Compaction: Compacting from empty l0 level?\n");
      return c;
    } else {
      c->targets_[0].push_back(current_->ss_[level][index]);
    }
    L0index = number;
  } else {
    for (size_t i = 0; i < current_->ss_[level].size(); i++) {
      SSMetaData* m = current_->ss_[level][i];
      if (compact_pointer_[level].empty() || icmp_.Compare(m->largest.Encode(), compact_pointer_[level]) > 0) {
        bool skip = false;
        for(uint64_t i = 0; i < 1 + NoFDBConfig::backgroud_thread_num; i++){
          if(i == number){
            continue;
          }
          std::vector<SSMetaData*> busy = meta_compations[i];
          for (const auto& m2 : busy) {
            if (m2->version_no == m->version_no) {
              skip = true;
              break;
            }
          }
          if(skip){
            break;
          }
        }
        if (skip) {
          continue;
        }
        c->targets_[0].push_back(m);
        max_lba_c -= m->LBAInfo.lba_count_;
        break;
      }
    }
    if (c->targets_[0].empty()) {
      if (current_->ss_[level].size() > 0){
        for (size_t i = 0; i < current_->ss_[level].size(); i = i + 2) {
          SSMetaData* m = current_->ss_[level][i];
          bool skip = false;
          for(uint64_t i = 0; i < 1 + NoFDBConfig::backgroud_thread_num; i++){
            if(i == number){
              continue;
            }
            std::vector<SSMetaData*> busy = meta_compations[i];
            for (const auto& m2 : busy) {
              if (m2->version_no == m->version_no) {
                skip = true;
                break;
              }
            }
            if(skip){
              break;
            }
          }
          if (!skip) {
            c->targets_[0].push_back(m);
            break;
          }
        }
        if (c->targets_[0].empty()) {
          c->busy_ = true;
          return c;
        }
      }else{
        NOFDB_LOG_ERROR("ERROR: Pick Compaction: Compacting from empty ln level?\n");
        return c;
      }
    }
  }

  c->version_ = current_;
  c->version_->Ref();

  // Files in level 0 may overlap each other, so pick up all overlapping ones
  // (if it fits in the next level...)
  // TEMP V disable, should be level==0, but this messes with deletes of the
  // circular log
  if (level == 0) {
    InternalKey smallest, largest;
    GetRange(c->targets_[0], &smallest, &largest);
    // Note that the next call will discard the file we placed in
    // c->inputs_[0] earlier and replace it with an overlapping set
    // which will include the picked file.
    std::vector<SSMetaData*> overlapping;
    current_->GetOverlappingInputs(0, &smallest, &largest, &overlapping);
    // c->targets_[0].clear();
    // max_lba_c = sstable_manager_->SpaceRemaining(level + 1);
    // max_lba_c = max_lba_c > 800000 ? 800000 : max_lba_c;
    for (auto target : overlapping) {
      if (target->version_no == L0index) {
        continue;
      }
      if (target->LBAInfo.lba_offset_ > max_lba_c) {
        break;
      }
      c->targets_[0].push_back(target);
      // FIXED: lba_offset_ --> lba_count_
      max_lba_c -= target->LBAInfo.lba_count_;
    }

    assert(!c->targets_[0].empty());
  }

  // TRACE: Compaction get second level
  SetupOtherInputs(c, max_lba_c);
  NOFDB_LOG_INFO(
      "INFO: Pick Compaction: from %u, with size %lu/%lu(%lud) %lu/%lu(%lud \n",
      level, c->targets_[0].size(), current_->ss_[level].size(),
      current_->ss_d_[level].size(), c->targets_[1].size(),
      current_->ss_[level + 1].size(), current_->ss_d_[level + 1].size());
  return c;
}

Status NoFDBVersionSet::RemoveObsoleteZones(NoFDBVersionEdit* edit) {
  Status s = Status::OK();
  for (const auto& deleted : edit->deleted_ss_) {
    table_cache_->Evict(deleted.second);
  }
  return s;
}

Status NoFDBVersionSet::RemoveObsoleteZonesBySSNumber(const uint64_t ss_number){
  Status status = Status::OK();
  table_cache_->Evict(ss_number);
  return status;
}

Status NoFDBVersionSet::RemoveIndexCacheBySSNumber(const uint64_t ss_number){
  Status status = Status::OK();
  this->_index_cache->Evict(ss_number);
  return status;
}

Status NoFDBVersionSet::DecodeFrom(const Slice& src, NoFDBVersionEdit* edit) {
  Status s = Status::OK();
  Slice input = Slice(src);
  uint32_t tag;
  Slice sub_input;
  NoFDBCommitTag committag;
  bool force = false;
  while (!force && s.ok() && GetVarint32(&input, &tag)) {
    committag = static_cast<NoFDBCommitTag>(tag);
    switch (committag) {
      case NoFDBCommitTag::kEdit:
        if (GetLengthPrefixedSlice(&input, &sub_input)) {
          s = edit->DecodeFrom(sub_input);
        } else {
          NOFDB_LOG_ERROR("ERROR: VersionSet: Decode corrupt edit data");
          s = Status::Corruption("VersionSet", "edit data");
        }
        break;
      case NoFDBCommitTag::kSSManager:
        // No longer supported
        return Status::Corruption();
        break;
      case NoFDBCommitTag::kClosing:
        force = true;
        break;
      default:
        NOFDB_LOG_ERROR("ERROR: VersionSet: Decode unknown tag");
        s = Status::Corruption("VersionSet", "unknown or unsupported tag");
        break;
    }
  }
  if (s.ok() && !input.empty() && !force) {
    NOFDB_LOG_ERROR("ERROR: VersionSet: Decode invalid tag");
    s = Status::Corruption("VersionSet", "invalid tag");
  }
  return s;
}

Status NoFDBVersionSet::Recover() {
  Status s;
  uint64_t start_manifest, end_manifest;
  std::string manifest_data;
  NoFDBVersionEdit edit;
  s = manifest_->Recover();
  if (s.ok()) {
    s = manifest_->ReadManifest(&manifest_data);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: VersionSet: Could not read manifest");
      printf("error reading manifest \n");
      return s;
    }
  }

  if (s.ok()) {
    s = DecodeFrom(manifest_data, &edit);
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: VersionSet: Corrupt manifest");
      return s;
    }
  }

  if (edit.has_last_sequence_) {
    SetLastSequence(edit.last_sequence_);
  }
  if (edit.has_next_ss_number) {
    ss_number_ = edit.ss_number;
  }

  // Install recovered edit
  s = LogAndApply(&edit, nullptr);

  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: VersionSet: Could not set current");
    return s;
  }

  uint64_t* level_used_block_nums = new uint64_t[NoFDBConfig::level_count]();
  for(uint64_t i = 0; i < NoFDBConfig::level_count; i++){
    level_used_block_nums[i] = 0;
    std::vector<SSMetaData*>& m = current_->ss_[i];
    for (size_t j = 0; j < m.size(); j++) {
      level_used_block_nums[i]++;
    }
    std::vector<SSMetaData*>& m_d = current_->ss_d_[i];
    for (size_t j = 0; j < m_d.size(); j++) {
      level_used_block_nums[i]++;
    }
  }
  // Recover log functionalities for L0 to LN.
  if (edit.has_fragmented_data_) {
    NOFDB_LOG_INFO("Recover fragmented_data: %s\n", edit.fragmented_data_.data());
    s = sstable_manager_->Recover(edit.fragmented_data_, level_used_block_nums);
  } else {
    s = Status::OK();//sstable_manager_->Recover("");
  }
  delete[] level_used_block_nums;
  RecalculateScore();

  if(!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: VersionSet: Corrupt LN peristency data");
  }

  // Setup numbers, temporary hack...
  if (ss_number_ == 0) {
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++) {
      std::vector<SSMetaData*>& m = current_->ss_[i];
      for (size_t j = 0; j < m.size(); j++) {
        uint64_t cur_ss_number = ss_number_;
        uint64_t new_ss_number =
            cur_ss_number > m[j]->version_no ? cur_ss_number : m[j]->version_no + 1;
        ss_number_ = new_ss_number;
      }
    }
  }
  if (ss_number_l0_ == 0) {
    for (uint8_t i = 0; i < 1; i++) {
      std::vector<SSMetaData*>& m = current_->ss_[i];
      for (size_t j = 0; j < m.size(); j++) {
        uint64_t cur_ss_number = ss_number_l0_;
        uint64_t new_ss_number = cur_ss_number > m[j]->L0.version_no
                                     ? cur_ss_number
                                     : m[j]->L0.version_no + 1;
        ss_number_l0_ = new_ss_number;
      }
    }
  }
  return Status::OK();
}

std::string NoFDBVersionSet::DebugString() {
  std::ostringstream result;
  for (uint8_t i = 0; i < NoFDBConfig::level_count; i++) {
    std::vector<SSMetaData*>& m = current_->ss_[i];
    result << "\tLevel " << i << ": " << m.size() + " tables \n";
  }
  return result.str();
}

}  // namespace ROCKSDB_NAMESPACE
