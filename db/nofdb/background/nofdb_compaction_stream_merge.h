#ifndef NOFDB_COMPACTION_STREAM_MERGE_H
#define NOFDB_COMPACTION_STREAM_MERGE_H

#include <cstddef>
#include <cstdint>
#include <vector>

#include "db/nofdb/background/nofdb_compaction_stream_input.h"
#include "rocksdb/comparator.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class NoFDBCompactionStreamMergeStatus : uint8_t {
  kNeedInput = 0,
  kReady,
  kExhausted,
  kFailed,
};

class NoFDBCompactionStreamMergeCursor {
 public:
  NoFDBCompactionStreamMergeCursor() = default;
  NoFDBCompactionStreamMergeCursor(
      const NoFDBCompactionStreamMergeCursor&) = delete;
  NoFDBCompactionStreamMergeCursor& operator=(
      const NoFDBCompactionStreamMergeCursor&) = delete;
  ~NoFDBCompactionStreamMergeCursor() = default;

  Status Reset(const Comparator* comparator,
               const std::vector<NoFDBCompactionStreamInput*>& inputs);
  Status Advance(NoFDBBackgroundIO* io);
  Status ConsumeTop(NoFDBBackgroundIO* io);
  void Clear();

  NoFDBCompactionStreamMergeStatus status() const { return status_; }
  bool Valid() const {
    return status_ == NoFDBCompactionStreamMergeStatus::kReady &&
           !heap_.empty();
  }
  Slice key() const;
  Slice value() const;
  size_t input_index() const;
  const Status& error() const { return error_; }

 private:
  struct HeapEntry {
    size_t input_index = 0;
  };

  struct HeapComparator {
    const Comparator* comparator = nullptr;
    const std::vector<NoFDBCompactionStreamInput*>* inputs = nullptr;
    bool operator()(const HeapEntry& a, const HeapEntry& b) const;
  };

  Status RebuildHeapIfReady();
  bool AllInputsReadyOrExhausted() const;
  void Fail(const Status& s);

  const Comparator* comparator_ = nullptr;
  std::vector<NoFDBCompactionStreamInput*> inputs_;
  std::vector<HeapEntry> heap_;
  NoFDBCompactionStreamMergeStatus status_ =
      NoFDBCompactionStreamMergeStatus::kNeedInput;
  Status error_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_COMPACTION_STREAM_MERGE_H
