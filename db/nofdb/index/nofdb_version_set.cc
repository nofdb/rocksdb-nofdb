#include "db/nofdb/index/nofdb_version_set.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "db/nofdb/background/nofdb_compaction_plan.h"
#include "db/nofdb/index/nofdb_compaction.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/io/nof_initiator.h"
#include "db/nofdb/io/nof_recovery_io.h"
#include "db/nofdb/meta/nofdb_metadata_codec.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_format.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "port/port.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "spdk/env.h"

namespace ROCKSDB_NAMESPACE {
void NoFDBVersionSetAsyncCommitContext::Reset() {
  state = NoFDBVersionSetAsyncCommitState::kFree;
  record_kind = NoFDBMetadataCommitRecordKind::kDelta;
  edit = nullptr;
  version_ref_lock = nullptr;
  version = nullptr;
  metadata_record.clear();
  pending_metadata_epoch = 0;
  manifest_io.Reset();
  status = Status::OK();
}

namespace {

constexpr uint64_t kVersionStateSectionBytes = 8 + 8 + 8;

void EncodeVersionStatePayload(uint64_t last_sequence,
                               uint64_t next_ss_number,
                               uint64_t next_l0_ss_number,
                               std::string* payload) {
  payload->assign(kVersionStateSectionBytes, '\0');
  EncodeFixed64(&(*payload)[0], last_sequence);
  EncodeFixed64(&(*payload)[8], next_ss_number);
  EncodeFixed64(&(*payload)[16], next_l0_ss_number);
}

Status DecodeVersionStatePayload(const Slice& payload,
                                 SequenceNumber* last_sequence,
                                 uint64_t* next_ss_number,
                                 uint64_t* next_l0_ss_number) {
  if (payload.size() < 16) {
    return Status::Corruption("NoFDB metadata version state truncated");
  }
  if (last_sequence != nullptr) {
    *last_sequence = DecodeFixed64(payload.data());
  }
  if (next_ss_number != nullptr) {
    *next_ss_number = DecodeFixed64(payload.data() + 8);
  }
  if (next_l0_ss_number != nullptr) {
    *next_l0_ss_number =
        payload.size() >= kVersionStateSectionBytes
            ? DecodeFixed64(payload.data() + 16)
            : 0;
  }
  return Status::OK();
}

Status AppendMetadataSection(nofdb_metadata::NoFDBMetadataSectionType type,
                             const std::string& payload,
                             std::string* body) {
  nofdb_metadata::NoFDBMetadataSectionHeader section;
  section.section_type = type;
  section.section_length = payload.size();
  char header[nofdb_metadata::kSectionHeaderSize];
  uint64_t encoded_len = 0;
  Status s = nofdb_metadata::EncodeSectionHeader(
      section, header, sizeof(header), &encoded_len);
  if (!s.ok()) {
    return s;
  }
  body->append(header, encoded_len);
  body->append(payload);
  return Status::OK();
}

nofdb_metadata::NoFDBSSTableMetadataEntryView MakeSSTableMetadataEntry(
    const SSMetaData& meta, nofdb_metadata::NoFDBSSTablePersistentState state) {
  nofdb_metadata::NoFDBSSTableMetadataEntryView entry;
  entry.sstable_id = meta.version_no;
  entry.state = state;
  entry.level = meta.level;
  entry.l0_stream = meta.L0.parallel_no;
  entry.l0_epoch = meta.L0.version_no;
  entry.lba_start = meta.LBAInfo.lba_start_;
  entry.lba_blocks = meta.LBAInfo.lba_count_;
  entry.used_blocks = meta.LBAInfo.lba_offset_;
  entry.smallest = meta.smallest.Encode();
  entry.largest = meta.largest.Encode();
  return entry;
}

Status AppendSSTableMetadataEntry(
    const nofdb_metadata::NoFDBSSTableMetadataEntryView& entry,
    std::string* payload) {
  const uint64_t entry_size = nofdb_metadata::SSTableMetadataEntrySize(entry);
  const size_t old_size = payload->size();
  payload->resize(old_size + entry_size);
  uint64_t encoded_len = 0;
  Status s = nofdb_metadata::EncodeSSTableMetadataEntry(
      entry, &(*payload)[old_size], entry_size, &encoded_len);
  if (!s.ok()) {
    payload->resize(old_size);
    return s;
  }
  payload->resize(old_size + encoded_len);
  return Status::OK();
}

void FillSSMetaFromEntry(
    const nofdb_metadata::NoFDBSSTableMetadataEntryView& entry,
    SSMetaData* meta) {
  *meta = SSMetaData();
  meta->version_no = entry.sstable_id;
  meta->level = entry.level;
  meta->L0.parallel_no = entry.l0_stream;
  meta->L0.version_no = entry.l0_epoch;
  meta->LBAInfo.lba_start_ = entry.lba_start;
  meta->LBAInfo.lba_count_ = entry.lba_blocks;
  meta->LBAInfo.lba_end_ = entry.lba_start + entry.lba_blocks;
  meta->LBAInfo.lba_offset_ = entry.used_blocks;
  if (!entry.smallest.empty()) {
    meta->smallest.DecodeFrom(entry.smallest);
  }
  if (!entry.largest.empty()) {
    meta->largest.DecodeFrom(entry.largest);
  }
}

nofdb_metadata::NoFDBOwnerWALStateFixedEntry MakeOwnerWALStateFixedEntry(
    const NoFDBOwnerWALStateEntry& entry) {
  nofdb_metadata::NoFDBOwnerWALStateFixedEntry fixed;
  fixed.owner_id = entry.owner_id;
  fixed.active_segment_id = entry.active_segment_id;
  fixed.active_generation = entry.active_generation;
  fixed.append_lba_offset = entry.append_lba_offset;
  fixed.next_record_index = entry.next_record_index;
  fixed.replay_start_segment_id = entry.replay_start_segment_id;
  fixed.replay_start_generation = entry.replay_start_generation;
  fixed.reclaim_segment_id = entry.reclaim_segment_id;
  fixed.reclaim_generation = entry.reclaim_generation;
  fixed.sealed_epoch_count =
      static_cast<uint32_t>(entry.sealed_epochs.size());
  return fixed;
}

nofdb_metadata::NoFDBOwnerWALEpochStateEntry MakeOwnerWALEpochStateEntry(
    const NoFDBOwnerWALEpochState& epoch) {
  nofdb_metadata::NoFDBOwnerWALEpochStateEntry out;
  out.memtable_epoch = epoch.memtable_epoch;
  out.wal_generation = epoch.wal_generation;
  out.first_record_index = epoch.first_record_index;
  out.last_record_index = epoch.last_record_index;
  out.start_lba_offset = epoch.start_lba_offset;
  out.end_lba_offset = epoch.end_lba_offset;
  return out;
}

Status AppendOwnerWALStatePayload(const NoFDBWALRecoveredState& state,
                                  std::string* payload) {
  if (payload == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL payload null");
  }
  payload->clear();
  for (const NoFDBOwnerWALStateEntry& owner : state.owners) {
    const size_t fixed_offset = payload->size();
    payload->resize(fixed_offset +
                    nofdb_metadata::kOwnerWALStateFixedSize);
    uint64_t encoded_len = 0;
    Status s = nofdb_metadata::EncodeOwnerWALStateFixedEntry(
        MakeOwnerWALStateFixedEntry(owner), &(*payload)[fixed_offset],
        nofdb_metadata::kOwnerWALStateFixedSize, &encoded_len);
    if (!s.ok()) {
      payload->resize(fixed_offset);
      return s;
    }
    payload->resize(fixed_offset + encoded_len);
    for (const NoFDBOwnerWALEpochState& epoch : owner.sealed_epochs) {
      const size_t epoch_offset = payload->size();
      payload->resize(epoch_offset +
                      nofdb_metadata::kOwnerWALEpochStateSize);
      s = nofdb_metadata::EncodeOwnerWALEpochStateEntry(
          MakeOwnerWALEpochStateEntry(epoch), &(*payload)[epoch_offset],
          nofdb_metadata::kOwnerWALEpochStateSize, &encoded_len);
      if (!s.ok()) {
        payload->resize(fixed_offset);
        return s;
      }
      payload->resize(epoch_offset + encoded_len);
    }
  }
  return Status::OK();
}

Status DecodeOwnerWALStatePayload(const Slice& payload,
                                  uint64_t owner_state_epoch,
                                  NoFDBWALRecoveredState* state) {
  if (state == nullptr) {
    return Status::InvalidArgument("NoFDB owner WAL state output null");
  }
  NoFDBWALRecoveredState decoded;
  decoded.owner_state_epoch = owner_state_epoch;
  uint64_t offset = 0;
  while (offset < payload.size()) {
    nofdb_metadata::NoFDBOwnerWALStateFixedEntry fixed;
    Status s = nofdb_metadata::DecodeOwnerWALStateFixedEntry(
        payload, &offset, &fixed);
    if (!s.ok()) {
      return s;
    }
    NoFDBOwnerWALStateEntry owner;
    owner.owner_id = fixed.owner_id;
    owner.active_segment_id = fixed.active_segment_id;
    owner.active_generation = fixed.active_generation;
    owner.append_lba_offset = fixed.append_lba_offset;
    owner.next_record_index = fixed.next_record_index;
    owner.replay_start_segment_id = fixed.replay_start_segment_id;
    owner.replay_start_generation = fixed.replay_start_generation;
    owner.reclaim_segment_id = fixed.reclaim_segment_id;
    owner.reclaim_generation = fixed.reclaim_generation;
    owner.sealed_epochs.reserve(fixed.sealed_epoch_count);
    for (uint32_t i = 0; i < fixed.sealed_epoch_count; ++i) {
      nofdb_metadata::NoFDBOwnerWALEpochStateEntry epoch_entry;
      s = nofdb_metadata::DecodeOwnerWALEpochStateEntry(
          payload, &offset, &epoch_entry);
      if (!s.ok()) {
        return s;
      }
      NoFDBOwnerWALEpochState epoch;
      epoch.memtable_epoch = epoch_entry.memtable_epoch;
      epoch.wal_generation = epoch_entry.wal_generation;
      epoch.first_record_index = epoch_entry.first_record_index;
      epoch.last_record_index = epoch_entry.last_record_index;
      epoch.start_lba_offset = epoch_entry.start_lba_offset;
      epoch.end_lba_offset = epoch_entry.end_lba_offset;
      owner.sealed_epochs.push_back(epoch);
    }
    decoded.owners.push_back(std::move(owner));
  }
  *state = std::move(decoded);
  return Status::OK();
}

}  // namespace

NoFDBVersionSet::NoFDBVersionSet(const InternalKeyComparator& icmp,
                                 NoFDBSSTableManager* sst_mgr,
                                 NoFDBManifest* manifest,
                                 const uint64_t lba_size)
    : dummy_versions_(this),
      current_(nullptr),
      icmp_(icmp),
      sstable_manager_(sst_mgr),
      manifest_(manifest),
      lba_size_(lba_size),
      last_sequence_(0),
      ss_number_(0),
      ss_number_l0_(0),
      logged_(false),
      recovered_wal_state_(),
      compact_pointer_(){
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
  // Diagnostic version number; keep it out of any performance decision.
  static uint64_t debug_number = 0;
  debug_number++;
  v->debug_nr_ = debug_number;
  NOFDB_LOG_DEBUG("DEBUG: added version %lu \n", debug_number);
}

void NoFDBVersionSet::GetLiveZones(const uint8_t level,
                                   std::set<uint64_t>& live) {
  if (level >= NoFDBConfig::level_count) {
    return;
  }
  // The caller must hold the DB's version/ref lock. This walks the live version
  // list and dereferences SSMetaData pointers that can be released when
  // AppendVersion() drops the previous current version.
  for (NoFDBVersion* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    v->Ref();
    const std::vector<SSMetaData*>& metas = v->ss_[level];
    for (auto& meta : metas) {
      if (meta != nullptr) {
        live.insert(meta->version_no);
      }
    }
    v->Unref();
  }
}

// S16-D02: retained for compaction reclaim accounting until the planner is
// fully separated from VersionSet state mutation.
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

Status NoFDBVersionSet::StartAsyncMetadataCommit(
    NoFDBVersionEdit* edit, SpinLock* lock_imm_and_version_ref,
    NoFDBBackgroundIO* io, NoFDBVersionSetAsyncCommitContext* ctx) {
  if (edit == nullptr || io == nullptr || ctx == nullptr) {
    return Status::InvalidArgument("NoFDB async metadata commit argument null");
  }
  if (ctx->state != NoFDBVersionSetAsyncCommitState::kFree ||
      ctx->version != nullptr) {
    return Status::InvalidArgument("NoFDB async metadata commit context busy");
  }

  ctx->Reset();
  ctx->edit = edit;
  ctx->version_ref_lock = lock_imm_and_version_ref;
  edit->SetLastSequence(LastSequence());

  NoFDBVersion* v = new NoFDBVersion(this);
  {
    Builder builder(this, current_);
    builder.Apply(edit);
    if (lock_imm_and_version_ref == nullptr) {
      builder.SaveTo(v);
    } else {
      lock_imm_and_version_ref->lock();
      builder.SaveTo(v);
      lock_imm_and_version_ref->unlock();
    }
  }
  ctx->version = v;

  const uint64_t previous_epoch = manifest_->metadata_epoch();
  const uint64_t metadata_epoch = previous_epoch + 1;
  const bool write_checkpoint =
      metadata_delta_count_since_checkpoint_ + 1 >=
      NoFDBConfig::metadata_checkpoint_delta_interval;
  auto owner_wal_state_for_checkpoint = [&]() -> const NoFDBWALRecoveredState* {
    if (edit->has_owner_wal_state_) {
      return &edit->owner_wal_state_;
    }
    if (!recovered_wal_state_.owners.empty()) {
      return &recovered_wal_state_;
    }
    return nullptr;
  };
  Status s;
  if (write_checkpoint) {
    s = BuildMetadataCheckpointRecord(v, metadata_epoch,
                                      owner_wal_state_for_checkpoint(),
                                      &ctx->metadata_record);
    ctx->record_kind = NoFDBMetadataCommitRecordKind::kCheckpoint;
  } else {
    s = BuildMetadataDeltaRecord(edit, previous_epoch, metadata_epoch,
                                 &ctx->metadata_record);
    ctx->record_kind = NoFDBMetadataCommitRecordKind::kDelta;
  }
  if (!s.ok()) {
    delete ctx->version;
    ctx->Reset();
    return s;
  }
  if (ctx->record_kind == NoFDBMetadataCommitRecordKind::kDelta &&
      ctx->metadata_record.size() >
          NoFDBConfig::metadata_max_delta_record_budget_bytes) {
    ctx->metadata_record.clear();
    s = BuildMetadataCheckpointRecord(v, metadata_epoch,
                                      owner_wal_state_for_checkpoint(),
                                      &ctx->metadata_record);
    if (!s.ok()) {
      delete ctx->version;
      ctx->Reset();
      return s;
    }
    ctx->record_kind = NoFDBMetadataCommitRecordKind::kCheckpoint;
  }

  s = manifest_->StartAsyncAppendMetadataRecord(Slice(ctx->metadata_record),
                                                io, &ctx->manifest_io);
  if (!s.ok()) {
    delete ctx->version;
    ctx->Reset();
    return s;
  }
  ctx->pending_metadata_epoch = metadata_epoch;
  ctx->state = NoFDBVersionSetAsyncCommitState::kWaitMetadataRecord;
  ctx->status = Status::OK();
  return Status::OK();
}

Status NoFDBVersionSet::PollAsyncMetadataCommit(
    NoFDBBackgroundIO* io, NoFDBVersionSetAsyncCommitContext* ctx,
    bool* done) {
  if (io == nullptr || ctx == nullptr || done == nullptr) {
    return Status::InvalidArgument("NoFDB async metadata commit poll null");
  }
  *done = false;

  auto fail_context = [&](const Status& status) -> Status {
    if (ctx->version != nullptr) {
      delete ctx->version;
      ctx->version = nullptr;
    }
    ctx->status = status;
    ctx->state = NoFDBVersionSetAsyncCommitState::kFailed;
    *done = true;
    return status;
  };

  switch (ctx->state) {
    case NoFDBVersionSetAsyncCommitState::kWaitMetadataRecord: {
      bool manifest_done = false;
      Status s = manifest_->PollAsyncCommit(io, &ctx->manifest_io,
                                            &manifest_done);
      if (!s.ok()) {
        return fail_context(s);
      }
      if (!manifest_done) {
        return Status::OK();
      }
      const uint64_t record_start_lba = ctx->manifest_io.record_start_lba;
      const uint64_t record_lba_count = ctx->manifest_io.record_lba_count;
      ctx->manifest_io.Reset();
      nofdb_metadata::NoFDBCurrentPointerRecord pointer;
      if (ctx->record_kind == NoFDBMetadataCommitRecordKind::kCheckpoint) {
        s = manifest_->BuildNextPointerForCheckpoint(
            ctx->pending_metadata_epoch, record_start_lba, record_lba_count,
            &pointer);
      } else {
        s = manifest_->BuildNextPointerForDelta(ctx->pending_metadata_epoch,
                                                record_start_lba,
                                                record_lba_count, &pointer);
      }
      if (!s.ok()) {
        return fail_context(s);
      }
      s = manifest_->StartAsyncPublishCurrentPointer(pointer, io,
                                                     &ctx->manifest_io);
      if (!s.ok()) {
        return fail_context(s);
      }
      ctx->state = NoFDBVersionSetAsyncCommitState::kWaitCurrentPointer;
      return Status::OK();
    }
    case NoFDBVersionSetAsyncCommitState::kWaitCurrentPointer: {
      bool current_done = false;
      Status s = manifest_->PollAsyncCommit(io, &ctx->manifest_io,
                                            &current_done);
      if (!s.ok()) {
        return fail_context(s);
      }
      if (!current_done) {
        return Status::OK();
      }

      if (ctx->version_ref_lock == nullptr) {
        AppendVersion(ctx->version);
      } else {
        ctx->version_ref_lock->lock();
        AppendVersion(ctx->version);
        ctx->version_ref_lock->unlock();
      }
      ctx->version = nullptr;
      if (ctx->edit != nullptr && ctx->edit->has_owner_wal_state_) {
        recovered_wal_state_ = ctx->edit->owner_wal_state_;
      }
      RecalculateScore();
      if (ctx->record_kind == NoFDBMetadataCommitRecordKind::kCheckpoint) {
        metadata_delta_count_since_checkpoint_ = 0;
      } else {
        ++metadata_delta_count_since_checkpoint_;
      }
      ctx->manifest_io.Reset();
      ctx->metadata_record.clear();
      ctx->status = Status::OK();
      ctx->state = NoFDBVersionSetAsyncCommitState::kDone;
      *done = true;
      return Status::OK();
    }
    case NoFDBVersionSetAsyncCommitState::kDone:
      *done = true;
      return Status::OK();
    case NoFDBVersionSetAsyncCommitState::kFailed:
      *done = true;
      return ctx->status.ok() ? Status::IOError("NoFDB async commit failed")
                              : ctx->status;
    case NoFDBVersionSetAsyncCommitState::kFree:
    default:
      return Status::InvalidArgument("NoFDB async metadata commit context inactive");
  }
}

// TRACE: Compaction
void NoFDBVersionSet::RecalculateScore() {
  NoFDBVersion* v = current_;
  uint8_t best_level = NoFDBConfig::level_count + 1;
  double best_score = -1;
  double score = 0;
  // S16-D02: this score is a planner input only. The final compaction planner
  // must use the async pipeline resource/admission model.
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

Status NoFDBVersionSet::BuildMetadataCheckpointRecord(
    NoFDBVersion* v, uint64_t metadata_epoch,
    const NoFDBWALRecoveredState* owner_wal_state, std::string* record) {
  if (v == nullptr || record == nullptr) {
    return Status::InvalidArgument("NoFDB checkpoint record argument null");
  }
  std::string body;
  std::string version_state;
  EncodeVersionStatePayload(LastSequence(), ss_number_.load(),
                            ss_number_l0_.load(), &version_state);
  Status s = AppendMetadataSection(
      nofdb_metadata::NoFDBMetadataSectionType::kVersionState,
      version_state, &body);
  if (!s.ok()) {
    return s;
  }

  std::string sstable_payload;
  for (uint8_t level = 0; level < NoFDBConfig::level_count; ++level) {
    for (const SSMetaData* meta : v->ss_[level]) {
      if (meta == nullptr) {
        continue;
      }
      s = AppendSSTableMetadataEntry(
          MakeSSTableMetadataEntry(
              *meta, nofdb_metadata::NoFDBSSTablePersistentState::kLive),
          &sstable_payload);
      if (!s.ok()) {
        return s;
      }
    }
    for (const SSMetaData* meta : v->ss_d_[level]) {
      if (meta == nullptr) {
        continue;
      }
      s = AppendSSTableMetadataEntry(
          MakeSSTableMetadataEntry(
              *meta, nofdb_metadata::NoFDBSSTablePersistentState::kDeleted),
          &sstable_payload);
      if (!s.ok()) {
        return s;
      }
    }
  }
  s = AppendMetadataSection(
      nofdb_metadata::NoFDBMetadataSectionType::kSSTableMetadata,
      sstable_payload, &body);
  if (!s.ok()) {
    return s;
  }
  uint32_t section_count = 2;
  if (owner_wal_state != nullptr && !owner_wal_state->owners.empty()) {
    std::string owner_wal_payload;
    s = AppendOwnerWALStatePayload(*owner_wal_state, &owner_wal_payload);
    if (!s.ok()) {
      return s;
    }
    s = AppendMetadataSection(
        nofdb_metadata::NoFDBMetadataSectionType::kOwnerWALState,
        owner_wal_payload, &body);
    if (!s.ok()) {
      return s;
    }
    section_count++;
  }

  nofdb_metadata::NoFDBMetadataCheckpointHeader header;
  header.metadata_epoch = metadata_epoch;
  header.last_sequence = LastSequence();
  header.next_sstable_id = ss_number_.load();
  header.section_count = section_count;

  const uint64_t capacity = nofdb_metadata::AlignMetadataSize(
      nofdb_metadata::kCheckpointHeaderSize + body.size(), lba_size_);
  record->assign(capacity, '\0');
  uint64_t logical_len = 0;
  uint64_t aligned_len = 0;
  s = nofdb_metadata::EncodeCheckpointRecord(
      header, Slice(body), lba_size_, &(*record)[0], record->size(),
      &logical_len, &aligned_len);
  if (!s.ok()) {
    record->clear();
    return s;
  }
  record->resize(aligned_len);
  return Status::OK();
}

Status NoFDBVersionSet::BuildMetadataDeltaRecord(NoFDBVersionEdit* edit,
                                                 uint64_t previous_epoch,
                                                 uint64_t metadata_epoch,
                                                 std::string* record) {
  if (edit == nullptr || record == nullptr) {
    return Status::InvalidArgument("NoFDB delta record argument null");
  }
  std::string body;
  std::string version_state;
  EncodeVersionStatePayload(LastSequence(), ss_number_.load(),
                            ss_number_l0_.load(), &version_state);
  Status s = AppendMetadataSection(
      nofdb_metadata::NoFDBMetadataSectionType::kVersionState,
      version_state, &body);
  if (!s.ok()) {
    return s;
  }

  std::string sstable_payload;
  for (const auto& added : edit->new_ss_) {
    const SSMetaData& meta = added.second;
    s = AppendSSTableMetadataEntry(
        MakeSSTableMetadataEntry(
            meta, nofdb_metadata::NoFDBSSTablePersistentState::kLive),
        &sstable_payload);
    if (!s.ok()) {
      return s;
    }
  }
  for (const auto& deleted : edit->deleted_ss_pers_) {
    const SSMetaData& meta = deleted.second;
    s = AppendSSTableMetadataEntry(
        MakeSSTableMetadataEntry(
            meta, nofdb_metadata::NoFDBSSTablePersistentState::kDeleted),
        &sstable_payload);
    if (!s.ok()) {
      return s;
    }
  }
  for (const auto& deleted_id : edit->deleted_ss_) {
    const uint8_t level = deleted_id.first;
    const uint64_t sstable_id = deleted_id.second;
    bool already_encoded = false;
    for (const auto& persisted : edit->deleted_ss_pers_) {
      if (persisted.first == level &&
          persisted.second.version_no == sstable_id) {
        already_encoded = true;
        break;
      }
    }
    if (already_encoded) {
      continue;
    }
    SSMetaData meta;
    meta.version_no = sstable_id;
    meta.level = level;
    s = AppendSSTableMetadataEntry(
        MakeSSTableMetadataEntry(
            meta, nofdb_metadata::NoFDBSSTablePersistentState::kDeleted),
        &sstable_payload);
    if (!s.ok()) {
      return s;
    }
  }
  for (const auto& removed : edit->removed_deleted_ss_) {
    SSMetaData meta;
    meta.version_no = removed.second;
    meta.level = removed.first;
    s = AppendSSTableMetadataEntry(
        MakeSSTableMetadataEntry(
            meta, nofdb_metadata::NoFDBSSTablePersistentState::kFree),
        &sstable_payload);
    if (!s.ok()) {
      return s;
    }
  }
  s = AppendMetadataSection(
      nofdb_metadata::NoFDBMetadataSectionType::kSSTableMetadata,
      sstable_payload, &body);
  if (!s.ok()) {
    return s;
  }
  uint32_t section_count = 2;
  if (edit->has_owner_wal_state_) {
    std::string owner_wal_payload;
    s = AppendOwnerWALStatePayload(edit->owner_wal_state_,
                                   &owner_wal_payload);
    if (!s.ok()) {
      return s;
    }
    s = AppendMetadataSection(
        nofdb_metadata::NoFDBMetadataSectionType::kOwnerWALState,
        owner_wal_payload, &body);
    if (!s.ok()) {
      return s;
    }
    section_count++;
  }

  nofdb_metadata::NoFDBMetadataDeltaHeader header;
  header.previous_epoch = previous_epoch;
  header.metadata_epoch = metadata_epoch;
  header.section_count = section_count;

  const uint64_t capacity = nofdb_metadata::AlignMetadataSize(
      nofdb_metadata::kDeltaHeaderSize + body.size(), lba_size_);
  record->assign(capacity, '\0');
  uint64_t logical_len = 0;
  uint64_t aligned_len = 0;
  s = nofdb_metadata::EncodeDeltaRecord(
      header, Slice(body), lba_size_, &(*record)[0], record->size(),
      &logical_len, &aligned_len);
  if (!s.ok()) {
    record->clear();
    return s;
  }
  record->resize(aligned_len);
  return Status::OK();
}

Status NoFDBVersionSet::DecodeMetadataBodyToEdit(
    const Slice& body, bool checkpoint_body, NoFDBVersionEdit* edit,
    SequenceNumber* last_sequence, uint64_t* next_ss_number,
    uint64_t* next_l0_ss_number, uint64_t owner_state_epoch,
    NoFDBWALRecoveredState* owner_wal_state) {
  if (edit == nullptr) {
    return Status::InvalidArgument("NoFDB metadata decode edit null");
  }
  uint64_t offset = 0;
  while (offset < body.size()) {
    nofdb_metadata::NoFDBMetadataSectionHeader section;
    Status s = nofdb_metadata::DecodeSectionHeader(body, &offset, &section);
    if (!s.ok()) {
      return s;
    }
    if (section.section_length > body.size() - offset) {
      return Status::Corruption("NoFDB metadata section length invalid");
    }
    Slice payload(body.data() + offset, section.section_length);
    switch (section.section_type) {
      case nofdb_metadata::NoFDBMetadataSectionType::kVersionState:
        s = DecodeVersionStatePayload(payload, last_sequence, next_ss_number,
                                      next_l0_ss_number);
        if (!s.ok()) {
          return s;
        }
        break;
      case nofdb_metadata::NoFDBMetadataSectionType::kSSTableMetadata: {
        uint64_t entry_offset = 0;
        while (entry_offset < payload.size()) {
          nofdb_metadata::NoFDBSSTableMetadataEntryView entry;
          s = nofdb_metadata::DecodeSSTableMetadataEntry(
              payload, &entry_offset, &entry);
          if (!s.ok()) {
            return s;
          }
          SSMetaData meta;
          FillSSMetaFromEntry(entry, &meta);
          switch (entry.state) {
            case nofdb_metadata::NoFDBSSTablePersistentState::kLive:
              edit->AddSSDefinition(entry.level, meta);
              break;
            case nofdb_metadata::NoFDBSSTablePersistentState::kDeleted:
            case nofdb_metadata::NoFDBSSTablePersistentState::kPendingReclaim:
              if (checkpoint_body) {
                edit->AddDeletedSSTable(entry.level, meta);
              } else {
                edit->RemoveSSDefinition(entry.level, meta);
              }
              break;
            case nofdb_metadata::NoFDBSSTablePersistentState::kFree:
              edit->RemoveDeletedSSTable(entry.level, meta);
              break;
          }
        }
        break;
      }
      case nofdb_metadata::NoFDBMetadataSectionType::kOwnerWALState:
        s = DecodeOwnerWALStatePayload(payload, owner_state_epoch,
                                       owner_wal_state);
        if (!s.ok()) {
          return s;
        }
        break;
      case nofdb_metadata::NoFDBMetadataSectionType::kAllocatorState:
      case nofdb_metadata::NoFDBMetadataSectionType::kAllocatorDelta:
      case nofdb_metadata::NoFDBMetadataSectionType::kCompactionState:
        // Structures are recognized here so recovery can skip sections that do
        // not affect the in-memory Version view in this step.
        break;
    }
    offset += section.section_length;
  }
  return Status::OK();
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

  if (level + 2 < NoFDBConfig::level_count) {
    current_->GetOverlappingInputs(level + 2, &all_start, &all_limit,
                                   &c->grandparents_);
  }

  compact_pointer_[level] = largest.Encode().ToString();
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

Status NoFDBVersionSet::PickCompactionPlan(uint8_t level,
                                           NoFDBCompactionPlan* plan) {
  if (plan == nullptr) {
    return Status::InvalidArgument("NoFDB compaction plan output is null");
  }
  plan->Reset();
  if (level + 1 >= NoFDBConfig::level_count) {
    return Status::InvalidArgument("NoFDB compaction level has no output level");
  }
  if (current_ == nullptr || current_->ss_[level].empty()) {
    return Status::Busy("NoFDB compaction source level is empty");
  }

  std::array<std::vector<SSMetaData*>,
             1 + NoFDBConfig::backgroud_thread_num>
      no_external_reservations;
  std::unique_ptr<NoFDBCompaction> candidate(
      PickCompaction(level, no_external_reservations, -1));
  if (candidate == nullptr) {
    return Status::InvalidArgument("NoFDB compaction candidate allocation failed");
  }
  return candidate->ExportPlan(plan);
}

// TRACE: Compaction
NoFDBCompaction* NoFDBVersionSet::PickCompaction(uint8_t level, const std::array<std::vector<SSMetaData*>, 1 + NoFDBConfig::backgroud_thread_num>& meta_compations, int number) {
  NoFDBCompaction* c;

  c = new NoFDBCompaction(this, level);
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
  (void)edit;
  return Status::OK();
}

Status NoFDBVersionSet::RemoveObsoleteZonesBySSNumber(const uint64_t ss_number){
  (void)ss_number;
  return Status::OK();
}

Status NoFDBVersionSet::BuildRuntimeIndexForMeta(
    SSMetaData* meta, NoFDBRecoveryIO* reader,
    const std::function<bool()>& should_yield) {
  if (meta == nullptr || reader == nullptr) {
    return Status::InvalidArgument("NoFDB runtime index rebuild input null");
  }
  if (std::atomic_load_explicit(&meta->runtime_index,
                                std::memory_order_acquire) != nullptr) {
    return Status::OK();
  }
  if (should_yield && should_yield()) {
    return Status::Busy("NoFDB runtime index rebuild yielded before start");
  }
  if (lba_size_ == 0 || meta->LBAInfo.lba_offset_ == 0) {
    return Status::Corruption("NoFDB runtime index rebuild invalid SST size");
  }
  if (meta->LBAInfo.lba_offset_ >
      std::numeric_limits<uint64_t>::max() / lba_size_) {
    return Status::InvalidArgument("NoFDB runtime index rebuild size overflow");
  }
  if (meta->LBAInfo.lba_start_ >
      std::numeric_limits<uint64_t>::max() / lba_size_) {
    return Status::InvalidArgument(
        "NoFDB runtime index rebuild offset overflow");
  }

  const uint64_t table_bytes = meta->LBAInfo.lba_offset_ * lba_size_;
  const uint64_t table_offset = meta->LBAInfo.lba_start_ * lba_size_;
  void* buffer = spdk_dma_zmalloc(table_bytes, lba_size_, nullptr);
  if (buffer == nullptr) {
    return Status::IOError("NoFDB runtime index rebuild DMA allocation failed");
  }

  ::NoFClient* nof_client = reader->nof_client();
  uint32_t max_read = 0;
  if (nof_client != nullptr && nof_client->get_nof_initiator() != nullptr) {
    max_read = nof_client->get_nof_initiator()->max_xfer_size();
  }
  if (max_read == 0 || max_read > table_bytes) {
    max_read = static_cast<uint32_t>(
        std::min<uint64_t>(table_bytes,
                           std::numeric_limits<uint32_t>::max()));
  }
  max_read = static_cast<uint32_t>((max_read / lba_size_) * lba_size_);
  if (max_read == 0) {
    spdk_dma_free(buffer);
    return Status::InvalidArgument("NoFDB runtime index rebuild chunk invalid");
  }

  char* out = static_cast<char*>(buffer);
  uint64_t copied = 0;
  Status status = Status::OK();
  while (copied < table_bytes) {
    if (should_yield && should_yield()) {
      spdk_dma_free(buffer);
      return Status::Busy("NoFDB runtime index rebuild yielded during read");
    }
    const uint64_t remaining = table_bytes - copied;
    const uint32_t chunk =
        static_cast<uint32_t>(std::min<uint64_t>(remaining, max_read));
    status = reader->ReadRange(table_offset + copied, out + copied, chunk,
                               NoFIOEngineSource::Other);
    if (!status.ok()) {
      spdk_dma_free(buffer);
      return status;
    }
    copied += chunk;
  }
  if (should_yield && should_yield()) {
    spdk_dma_free(buffer);
    return Status::Busy("NoFDB runtime index rebuild yielded before decode");
  }

  NoFDBSSTableView view;
  status = NoFDBSSTableFormat::Decode(
      static_cast<char*>(buffer), table_bytes, &view,
      NoFDBSSTableBufferOwner::kSpdkDma);
  if (!status.ok()) {
    NoFDBSSTableFormat::ReleaseOwnedBuffer(&view);
    return status;
  }
  std::shared_ptr<SSTableIndexCompressed> index(new SSTableIndexCompressed(
      icmp_.user_comparator(), view, table_offset, lba_size_, should_yield));
  if (!index->ok()) {
    Status index_status = index->status();
    if (index_status.IsBusy()) {
      return index_status;
    }
    return Status::Corruption("NoFDB runtime index rebuild failed");
  }
  std::atomic_store_explicit(&meta->runtime_index, index,
                             std::memory_order_release);
  return Status::OK();
}

Status NoFDBVersionSet::EnsureRuntimeIndexForMeta(
    SSMetaData* meta, NoFDBRecoveryIO* reader,
    const std::function<bool()>& should_yield) {
  if (meta == nullptr || reader == nullptr) {
    return Status::InvalidArgument("NoFDB runtime index ensure input null");
  }
  if (std::atomic_load_explicit(&meta->runtime_index,
                                std::memory_order_acquire) != nullptr) {
    return Status::OK();
  }
  if (meta->runtime_index_mutex == nullptr) {
    return Status::Corruption("NoFDB runtime index mutex missing");
  }

  std::lock_guard<std::mutex> guard(*meta->runtime_index_mutex);
  if (std::atomic_load_explicit(&meta->runtime_index,
                                std::memory_order_acquire) != nullptr) {
    return Status::OK();
  }
  return BuildRuntimeIndexForMeta(meta, reader, should_yield);
}

Status NoFDBVersionSet::RebuildOneRuntimeIndex(
    ::NoFClient* nof_client, uint64_t* rebuilt_count,
    const std::function<bool()>& should_yield) {
  if (nof_client == nullptr) {
    return Status::InvalidArgument("NoFDB runtime index rebuild client null");
  }
  if (rebuilt_count != nullptr) {
    *rebuilt_count = 0;
  }

  SSMetaData* target = nullptr;
  for (uint8_t level = 0; level < NoFDBConfig::level_count && target == nullptr;
       ++level) {
    for (SSMetaData* meta : current_->ss_[level]) {
      if (meta != nullptr &&
          std::atomic_load_explicit(&meta->runtime_index,
                                    std::memory_order_acquire) == nullptr) {
        target = meta;
        break;
      }
    }
  }
  if (target == nullptr) {
    return Status::OK();
  }
  if (should_yield && should_yield()) {
    return Status::Busy("NoFDB runtime index rebuild yielded before prepare");
  }

  NoFDBRecoveryIO reader(nof_client);
  Status status = reader.Prepare(1);
  if (!status.ok()) {
    return status;
  }
  const bool missing_before =
      std::atomic_load_explicit(&target->runtime_index,
                                std::memory_order_acquire) == nullptr;
  status = EnsureRuntimeIndexForMeta(target, &reader, should_yield);
  Status finish_status = reader.Finish();
  if (!status.ok()) {
    return status;
  }
  if (!finish_status.ok()) {
    return finish_status;
  }
  if (missing_before &&
      std::atomic_load_explicit(&target->runtime_index,
                                std::memory_order_acquire) != nullptr &&
      rebuilt_count != nullptr) {
    *rebuilt_count = 1;
  }
  return Status::OK();
}

Status NoFDBVersionSet::RebuildRuntimeIndexes(
    ::NoFClient* nof_client, uint64_t* rebuilt_count,
    const std::function<bool()>& should_yield) {
  if (nof_client == nullptr) {
    return Status::InvalidArgument("NoFDB runtime index rebuild client null");
  }
  if (rebuilt_count != nullptr) {
    *rebuilt_count = 0;
  }
  for (;;) {
    uint64_t one_rebuilt = 0;
    Status status =
        RebuildOneRuntimeIndex(nof_client, &one_rebuilt, should_yield);
    if (!status.ok()) {
      return status;
    }
    if (one_rebuilt == 0) {
      break;
    }
    if (rebuilt_count != nullptr) {
      *rebuilt_count += one_rebuilt;
    }
  }
  return Status::OK();
}

Status NoFDBVersionSet::Recover() {
  nofdb_metadata::NoFDBMetadataRecoveredState state;
  Status s = manifest_->RecoverPublishedMetadata(&state);
  if (!s.ok()) {
    return s;
  }
  return RecoverReadOnly(state);
}

Status NoFDBVersionSet::InitializeFreshMetadata(
    const NoFDBWALRecoveredState* owner_wal_state) {
  SetLastSequence(0);
  ss_number_ = 1;
  ss_number_l0_ = 1;
  recovered_wal_state_ =
      owner_wal_state == nullptr ? NoFDBWALRecoveredState()
                                 : *owner_wal_state;
  std::string checkpoint_record;
  Status s = BuildMetadataCheckpointRecord(current_, 1, owner_wal_state,
                                           &checkpoint_record);
  if (!s.ok()) {
    return s;
  }
  metadata_delta_count_since_checkpoint_ = 0;
  return manifest_->WriteInitialCheckpointForFreshOpen(Slice(checkpoint_record));
}

Status NoFDBVersionSet::RecoverReadOnly(
    const nofdb_metadata::NoFDBMetadataRecoveredState& state) {
  if (state.checkpoint_record.size() < nofdb_metadata::kCheckpointHeaderSize) {
    return Status::Corruption("NoFDB metadata checkpoint missing");
  }
  nofdb_metadata::NoFDBMetadataCheckpointHeader checkpoint_header;
  Status s = nofdb_metadata::DecodeCheckpointHeader(
      state.checkpoint_record.data(), state.checkpoint_record.size(),
      lba_size_, &checkpoint_header);
  if (!s.ok()) {
    return s;
  }

  NoFDBVersionEdit edit;
  SequenceNumber recovered_last_sequence = checkpoint_header.last_sequence;
  uint64_t recovered_next_ss_number = checkpoint_header.next_sstable_id;
  uint64_t recovered_next_l0_ss_number = 0;
  NoFDBWALRecoveredState recovered_wal_state;
  Slice checkpoint_body(
      state.checkpoint_record.data() + nofdb_metadata::kCheckpointHeaderSize,
      checkpoint_header.body_length);
  s = DecodeMetadataBodyToEdit(checkpoint_body, true, &edit,
                               &recovered_last_sequence,
                               &recovered_next_ss_number,
                               &recovered_next_l0_ss_number,
                               checkpoint_header.metadata_epoch,
                               &recovered_wal_state);
  if (!s.ok()) {
    return s;
  }

  uint64_t expected_previous_epoch = checkpoint_header.metadata_epoch;
  for (const std::string& delta_record : state.delta_records) {
    nofdb_metadata::NoFDBMetadataDeltaHeader delta_header;
    s = nofdb_metadata::DecodeDeltaHeader(
        delta_record.data(), delta_record.size(), lba_size_, &delta_header);
    if (!s.ok()) {
      return s;
    }
    if (delta_header.previous_epoch != expected_previous_epoch) {
      return Status::Corruption("NoFDB metadata delta epoch mismatch");
    }
    Slice delta_body(delta_record.data() + nofdb_metadata::kDeltaHeaderSize,
                     delta_header.body_length);
    s = DecodeMetadataBodyToEdit(delta_body, false, &edit,
                                 &recovered_last_sequence,
                                 &recovered_next_ss_number,
                                 &recovered_next_l0_ss_number,
                                 delta_header.metadata_epoch,
                                 &recovered_wal_state);
    if (!s.ok()) {
      return s;
    }
    expected_previous_epoch = delta_header.metadata_epoch;
  }

  NoFDBVersion* recovered = new NoFDBVersion(this);
  {
    Builder builder(this, current_);
    builder.Apply(&edit);
    builder.SaveTo(recovered);
  }
  AppendVersion(recovered);
  SetLastSequence(recovered_last_sequence);
  if (recovered_next_ss_number != 0) {
    ss_number_ = recovered_next_ss_number;
  }
  if (recovered_next_l0_ss_number != 0) {
    ss_number_l0_ = recovered_next_l0_ss_number;
  }
  recovered_wal_state_ = recovered_wal_state;
  metadata_delta_count_since_checkpoint_ = state.delta_records.size();
  RecalculateScore();
  return Status::OK();
}

std::string NoFDBVersionSet::DebugString() {
  std::ostringstream result;
  for (uint8_t i = 0; i < NoFDBConfig::level_count; i++) {
    std::vector<SSMetaData*>& m = current_->ss_[i];
    result << "\tLevel " << i << ": " << m.size() << " tables \n";
  }
  return result.str();
}

}  // namespace ROCKSDB_NAMESPACE
