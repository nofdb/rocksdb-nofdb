#include "db/nofdb/background/nofdb_compaction_stream_merge.h"

#include <algorithm>

namespace ROCKSDB_NAMESPACE {

bool NoFDBCompactionStreamMergeCursor::HeapComparator::operator()(
    const HeapEntry& a, const HeapEntry& b) const {
  const NoFDBCompactionStreamInput* left = (*inputs)[a.input_index];
  const NoFDBCompactionStreamInput* right = (*inputs)[b.input_index];
  const int cmp = comparator->Compare(left->key(), right->key());
  if (cmp != 0) {
    return cmp > 0;
  }
  return a.input_index > b.input_index;
}

Status NoFDBCompactionStreamMergeCursor::Reset(
    const Comparator* comparator,
    const std::vector<NoFDBCompactionStreamInput*>& inputs) {
  if (comparator == nullptr) {
    return Status::InvalidArgument("NoFDB stream merge comparator is null");
  }
  comparator_ = comparator;
  inputs_ = inputs;
  heap_.clear();
  error_ = Status::OK();
  status_ = NoFDBCompactionStreamMergeStatus::kNeedInput;
  return RebuildHeapIfReady();
}

Status NoFDBCompactionStreamMergeCursor::Advance(NoFDBBackgroundIO* io) {
  if (io == nullptr) {
    return Status::InvalidArgument("NoFDB stream merge I/O is null");
  }
  if (status_ == NoFDBCompactionStreamMergeStatus::kFailed ||
      status_ == NoFDBCompactionStreamMergeStatus::kExhausted ||
      status_ == NoFDBCompactionStreamMergeStatus::kReady) {
    return Status::OK();
  }

  for (NoFDBCompactionStreamInput* input : inputs_) {
    if (input == nullptr) {
      Status s = Status::InvalidArgument("NoFDB stream merge input is null");
      Fail(s);
      return s;
    }
    if (input->status() == NoFDBCompactionStreamInputStatus::kNeedInput) {
      Status s = input->Advance(io);
      if (!s.ok()) {
        Fail(s);
        return s;
      }
    }
    if (input->status() == NoFDBCompactionStreamInputStatus::kFailed) {
      Status s = input->error();
      Fail(s);
      return s;
    }
  }
  return RebuildHeapIfReady();
}

Status NoFDBCompactionStreamMergeCursor::ConsumeTop(NoFDBBackgroundIO* io) {
  if (!Valid()) {
    return Status::Busy("NoFDB stream merge cursor is not ready");
  }
  std::pop_heap(heap_.begin(), heap_.end(),
                HeapComparator{comparator_, &inputs_});
  const HeapEntry top = heap_.back();
  heap_.pop_back();

  Status s = inputs_[top.input_index]->Next(io);
  if (!s.ok()) {
    Fail(s);
    return s;
  }
  status_ = NoFDBCompactionStreamMergeStatus::kNeedInput;
  return RebuildHeapIfReady();
}

void NoFDBCompactionStreamMergeCursor::Clear() {
  comparator_ = nullptr;
  inputs_.clear();
  heap_.clear();
  status_ = NoFDBCompactionStreamMergeStatus::kNeedInput;
  error_ = Status::OK();
}

Slice NoFDBCompactionStreamMergeCursor::key() const {
  if (!Valid()) {
    return Slice();
  }
  return inputs_[heap_.front().input_index]->key();
}

Slice NoFDBCompactionStreamMergeCursor::value() const {
  if (!Valid()) {
    return Slice();
  }
  return inputs_[heap_.front().input_index]->value();
}

size_t NoFDBCompactionStreamMergeCursor::input_index() const {
  if (!Valid()) {
    return 0;
  }
  return heap_.front().input_index;
}

Status NoFDBCompactionStreamMergeCursor::RebuildHeapIfReady() {
  if (!AllInputsReadyOrExhausted()) {
    status_ = NoFDBCompactionStreamMergeStatus::kNeedInput;
    heap_.clear();
    return Status::OK();
  }

  heap_.clear();
  heap_.reserve(inputs_.size());
  for (size_t i = 0; i < inputs_.size(); ++i) {
    NoFDBCompactionStreamInput* input = inputs_[i];
    if (input == nullptr) {
      Status s = Status::InvalidArgument("NoFDB stream merge input is null");
      Fail(s);
      return s;
    }
    if (input->ready()) {
      heap_.push_back(HeapEntry{i});
    }
  }
  std::make_heap(heap_.begin(), heap_.end(),
                 HeapComparator{comparator_, &inputs_});
  status_ = heap_.empty() ? NoFDBCompactionStreamMergeStatus::kExhausted
                          : NoFDBCompactionStreamMergeStatus::kReady;
  return Status::OK();
}

bool NoFDBCompactionStreamMergeCursor::AllInputsReadyOrExhausted() const {
  for (const NoFDBCompactionStreamInput* input : inputs_) {
    if (input == nullptr) {
      return false;
    }
    const NoFDBCompactionStreamInputStatus input_status = input->status();
    if (input_status == NoFDBCompactionStreamInputStatus::kFailed) {
      return true;
    }
    if (input_status != NoFDBCompactionStreamInputStatus::kReady &&
        input_status != NoFDBCompactionStreamInputStatus::kExhausted) {
      return false;
    }
  }
  return true;
}

void NoFDBCompactionStreamMergeCursor::Fail(const Status& s) {
  error_ = s.ok() ? Status::Corruption("NoFDB stream merge failed") : s;
  status_ = NoFDBCompactionStreamMergeStatus::kFailed;
}

}  // namespace ROCKSDB_NAMESPACE
