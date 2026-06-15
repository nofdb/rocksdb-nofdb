#include "db/nofdb/background/nofdb_compaction_output.h"

#include <limits>

#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/table/nofdb_sstable_format.h"

namespace ROCKSDB_NAMESPACE {

NoFDBCompactionOutputWriter::~NoFDBCompactionOutputWriter() {
  ClearCommittedOutputs();
}

Status NoFDBCompactionOutputWriter::Init(
    uint8_t output_level, NoFDBSSTableAllocator* allocator,
    const Comparator* comparator, uint64_t max_table_bytes) {
  if (state_ != State::kIdle || active_io_ != nullptr ||
      active_lba_allocated_) {
    return Status::Busy(
        "NoFDB compaction output writer must be reset before init");
  }
  if (!committed_outputs_.empty()) {
    return Status::Busy(
        "NoFDB compaction committed outputs must be taken before init");
  }
  if (allocator == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output allocator is null");
  }
  if (comparator == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output comparator is null");
  }
  if (output_level >= NoFDBConfig::level_count) {
    return Status::InvalidArgument("NoFDB compaction output level invalid");
  }
  output_level_ = output_level;
  allocator_ = allocator;
  comparator_ = comparator;
  lba_size_ = allocator_->GetLbaSize();
  if (lba_size_ == 0) {
    return Status::InvalidArgument("NoFDB compaction output LBA size is zero");
  }
  max_table_bytes_ =
      max_table_bytes == 0
          ? NoFDBConfig::level_sstable_max_size_in_bytes[output_level_]
          : max_table_bytes;
  if (max_table_bytes_ == 0 ||
      max_table_bytes_ > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("NoFDB compaction output size invalid");
  }
  state_ = State::kIdle;
  active_desc_ = NoFDBSSTableWriteDescriptor();
  active_lba_range_ = {0, 0};
  active_lba_allocated_ = false;
  active_io_ = nullptr;
  active_meta_ = SSMetaData();
  ClearCommittedOutputs();
  builder_.Abandon();
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::StartBuilder(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output I/O is null");
  }
  if (allocator_ == nullptr || lba_size_ == 0) {
    return Status::InvalidArgument("NoFDB compaction output not initialized");
  }
  if (state_ != State::kIdle) {
    return Status::InvalidArgument("NoFDB compaction output is not idle");
  }

  NoFDBBackgroundIOHandle* handle = nullptr;
  Status s = io->AllocateOutputSSTIO(max_table_bytes_, &handle);
  if (!s.ok()) {
    return s;
  }

  active_meta_ = SSMetaData();
  active_meta_.level = output_level_;
  active_desc_ = NoFDBSSTableWriteDescriptor();
  active_lba_range_ = {0, 0};
  active_lba_allocated_ = false;
  active_io_ = handle;

  s = builder_.Reset(&active_meta_, static_cast<char*>(active_io_->buffer()),
                     active_io_->buffer_capacity(), lba_size_,
                     NoFIOEngineSource::Compaction);
  if (!s.ok()) {
    io->ReleaseIO(active_io_);
    ClearActiveState();
    return s;
  }
  state_ = State::kBuilding;
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::Apply(const Slice& key, const Slice& value,
                                          NoFDBBackgroundIO* io,
                                          bool* accepted) {
  if (accepted == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output accepted is null");
  }
  *accepted = false;
  if (state_ == State::kWriteSubmitted) {
    return Status::Busy("NoFDB compaction output write in flight");
  }
  if (state_ == State::kIdle) {
    Status s = StartBuilder(io);
    if (!s.ok()) {
      return s;
    }
  }
  if (state_ != State::kBuilding) {
    return Status::InvalidArgument("NoFDB compaction output state invalid");
  }

  if (builder_.kv_count() > 0 &&
      builder_.WouldExceed(key, value, max_table_bytes_)) {
    Status s = SubmitActiveBuilder(io);
    if (!s.ok()) {
      return s;
    }
    return Status::Busy("NoFDB compaction output write submitted");
  }
  if (builder_.kv_count() == 0 &&
      builder_.WouldExceed(key, value, max_table_bytes_)) {
    return Status::NoSpace("NoFDB compaction record exceeds SSTable size");
  }

  Status s = builder_.Apply(key, value);
  if (!s.ok()) {
    return s;
  }
  *accepted = true;
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::SubmitActiveBuilder(
    NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output I/O is null");
  }
  if (state_ != State::kBuilding || active_io_ == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output builder missing");
  }
  if (builder_.kv_count() == 0) {
    return Status::InvalidArgument("NoFDB compaction output is empty");
  }

  Status s = allocator_->AllocateSSTableAddr(output_level_, active_lba_range_);
  if (!s.ok()) {
    return s;
  }
  active_lba_allocated_ = true;

  s = builder_.Finalize(&active_desc_);
  if (!s.ok()) {
    ReleaseActiveLba().PermitUncheckedError();
    return s;
  }

  if (active_lba_range_.second < active_lba_range_.first ||
      active_desc_.lba_offset_blocks >
          active_lba_range_.second - active_lba_range_.first) {
    ReleaseActiveLba().PermitUncheckedError();
    return Status::NoSpace("NoFDB compaction output exceeds allocated LBA");
  }
  SSMetaData::SetLBAInfo(&active_meta_, active_lba_range_.first,
                         active_lba_range_.second);
  SSMetaData::SetLBAOffset(&active_meta_, active_desc_.lba_offset_blocks);
  active_desc_.lba_start = active_lba_range_.first;
  active_desc_.lba_end = active_lba_range_.second;
  active_desc_.io_handle = active_io_;

  s = active_desc_.Validate(lba_size_);
  if (!s.ok()) {
    ReleaseActiveLba().PermitUncheckedError();
    return s;
  }
  if (active_desc_.bytes > std::numeric_limits<uint32_t>::max()) {
    ReleaseActiveLba().PermitUncheckedError();
    return Status::InvalidArgument("NoFDB compaction output write too large");
  }

  if (active_lba_range_.first >
      std::numeric_limits<uint64_t>::max() / lba_size_) {
    ReleaseActiveLba().PermitUncheckedError();
    return Status::InvalidArgument("NoFDB compaction output offset overflow");
  }
  const uint64_t offset = active_lba_range_.first * lba_size_;
  s = io->SubmitWrite(active_io_, offset, static_cast<uint32_t>(active_desc_.bytes),
                      NoFIOEngineSource::Compaction);
  if (!s.ok()) {
    ReleaseActiveLba().PermitUncheckedError();
    builder_.Abandon();
    io->ReleaseIO(active_io_).PermitUncheckedError();
    ClearActiveState();
    return s;
  }
  state_ = State::kWriteSubmitted;
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::AdvanceActiveWrite(
    NoFDBBackgroundIO* io, bool* completed) {
  if (completed == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output completed is null");
  }
  *completed = false;
  if (state_ != State::kWriteSubmitted) {
    return Status::OK();
  }
  Status s = CompleteActiveWrite(io);
  if (s.ok()) {
    *completed = true;
  }
  return s;
}

Status NoFDBCompactionOutputWriter::CompleteActiveWrite(NoFDBBackgroundIO* io) {
  if (io == nullptr || active_io_ == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output write input null");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  Status s = io->CheckDone(active_io_, &completion);
  if (!s.ok()) {
    return s;
  }
  if (completion == NoFIOCompletionStatus::InProgress) {
    return Status::Busy("NoFDB compaction output write in progress");
  }

  NoFIOResult result = NoFOpAck::Failed;
  s = io->Reap(active_io_, &result);
  if (!s.ok() || result != NoFOpAck::Succeeded) {
    ReleaseActiveLba().PermitUncheckedError();
    io->ReleaseIO(active_io_).PermitUncheckedError();
    builder_.Abandon();
    ClearActiveState();
    return s.ok() ? Status::IOError("NoFDB compaction output write failed") : s;
  }

  SSTableIndexCompressed* index = nullptr;
  s = BuildPendingIndex(&index);
  if (!s.ok()) {
    ReleaseActiveLba().PermitUncheckedError();
    io->ReleaseIO(active_io_).PermitUncheckedError();
    builder_.Abandon();
    ClearActiveState();
    return s;
  }
  NoFDBCompactionOutputRecord output;
  output.meta = SSMetaData::copy_simple(active_meta_);
  output.index = index;
  committed_outputs_.push_back(output);
  builder_.Abandon();
  s = io->ReleaseIO(active_io_);
  if (!s.ok()) {
    return s;
  }
  ClearActiveState();
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::Finish(NoFDBBackgroundIO* io, bool* done) {
  if (done == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output done is null");
  }
  *done = false;
  if (state_ == State::kWriteSubmitted) {
    return Status::Busy("NoFDB compaction output write in flight");
  }
  if (state_ == State::kIdle) {
    *done = true;
    return Status::OK();
  }
  if (builder_.kv_count() == 0) {
    builder_.Abandon();
    if (active_io_ != nullptr) {
      if (io == nullptr) {
        return Status::InvalidArgument(
            "NoFDB compaction output finish I/O null");
      }
      Status s = io->ReleaseIO(active_io_);
      if (!s.ok()) {
        return s;
      }
    }
    ClearActiveState();
    *done = true;
    return Status::OK();
  }
  Status s = SubmitActiveBuilder(io);
  if (!s.ok()) {
    return s;
  }
  return Status::Busy("NoFDB compaction final output write submitted");
}

Status NoFDBCompactionOutputWriter::TakeCommittedMetas(
    std::vector<SSMetaData>* metas) {
  if (metas == nullptr) {
    return Status::InvalidArgument("NoFDB compaction committed output is null");
  }
  for (NoFDBCompactionOutputRecord& output : committed_outputs_) {
    metas->push_back(output.meta);
  }
  ClearCommittedOutputs();
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::TakeCommittedOutputs(
    std::vector<NoFDBCompactionOutputRecord>* outputs) {
  if (outputs == nullptr) {
    return Status::InvalidArgument("NoFDB compaction committed output is null");
  }
  for (NoFDBCompactionOutputRecord& output : committed_outputs_) {
    outputs->push_back(output);
    output.index = nullptr;
  }
  committed_outputs_.clear();
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::Reset(NoFDBBackgroundIO* io) {
  if (state_ == State::kWriteSubmitted) {
    return Status::Busy("NoFDB compaction output write must complete first");
  }
  if (active_lba_allocated_) {
    Status s = ReleaseActiveLba();
    if (!s.ok()) {
      return s;
    }
  }
  builder_.Abandon();
  if (active_io_ != nullptr) {
    if (io == nullptr) {
      return Status::InvalidArgument("NoFDB compaction output reset I/O null");
    }
    Status s = io->ReleaseIO(active_io_);
    if (!s.ok()) {
      return s;
    }
  }
  ClearActiveState();
  ClearCommittedOutputs();
  return Status::OK();
}

Status NoFDBCompactionOutputWriter::BuildPendingIndex(
    SSTableIndexCompressed** index) {
  if (index == nullptr) {
    return Status::InvalidArgument("NoFDB compaction index output is null");
  }
  *index = nullptr;
  if (comparator_ == nullptr || allocator_ == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output index state null");
  }

  NoFDBSSTableView view;
  Status s = NoFDBSSTableFormat::Decode(
      active_desc_.data, active_desc_.bytes, &view,
      NoFDBSSTableBufferOwner::kNone);
  if (!s.ok()) {
    return s;
  }
  SSTableIndexCompressed* built = new SSTableIndexCompressed(
      comparator_, view, active_desc_.lba_start * allocator_->GetLbaSize(),
      allocator_->GetLbaSize());
  if (!built->ok()) {
    delete built;
    return Status::Corruption("NoFDB compaction output index build failed");
  }
  *index = built;
  return Status::OK();
}

void NoFDBCompactionOutputWriter::ClearCommittedOutputs() {
  for (NoFDBCompactionOutputRecord& output : committed_outputs_) {
    delete output.index;
    output.index = nullptr;
  }
  committed_outputs_.clear();
}

Status NoFDBCompactionOutputWriter::ReleaseActiveLba() {
  if (!active_lba_allocated_) {
    return Status::OK();
  }
  if (allocator_ == nullptr) {
    return Status::InvalidArgument("NoFDB compaction output allocator is null");
  }
  Status s = allocator_->CollectSSTableAddr(output_level_, active_lba_range_);
  active_lba_allocated_ = false;
  active_lba_range_ = {0, 0};
  return s;
}

void NoFDBCompactionOutputWriter::ClearActiveState() {
  state_ = State::kIdle;
  active_io_ = nullptr;
  active_meta_ = SSMetaData();
  active_desc_ = NoFDBSSTableWriteDescriptor();
  active_lba_range_ = {0, 0};
  active_lba_allocated_ = false;
}

}  // namespace ROCKSDB_NAMESPACE
