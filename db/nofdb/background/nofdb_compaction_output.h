#ifndef NOFDB_COMPACTION_OUTPUT_H
#define NOFDB_COMPACTION_OUTPUT_H

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "db/nofdb/background/nofdb_background_io.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_sstable_async_io.h"
#include "db/nofdb/table/nofdb_sstable_build_context.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Comparator;
class SSTableIndexCompressed;

struct NoFDBCompactionOutputRecord {
  SSMetaData meta;
};

class NoFDBCompactionOutputWriter {
 public:
  enum class State : uint8_t {
    kIdle = 0,
    kBuilding,
    kWriteSubmitted,
  };

  NoFDBCompactionOutputWriter() = default;
  NoFDBCompactionOutputWriter(const NoFDBCompactionOutputWriter&) = delete;
  NoFDBCompactionOutputWriter& operator=(
      const NoFDBCompactionOutputWriter&) = delete;
  ~NoFDBCompactionOutputWriter();

  Status Init(uint8_t output_level, NoFDBSSTableAllocator* allocator,
              const Comparator* comparator, uint64_t max_table_bytes = 0);
  Status Apply(const Slice& key, const Slice& value, NoFDBBackgroundIO* io,
               bool* accepted);
  Status Finish(NoFDBBackgroundIO* io, bool* done);
  Status AdvanceActiveWrite(NoFDBBackgroundIO* io, bool* completed);
  Status TakeCommittedMetas(std::vector<SSMetaData>* metas);
  Status TakeCommittedOutputs(std::vector<NoFDBCompactionOutputRecord>* outputs);
  Status Reset(NoFDBBackgroundIO* io);

  State state() const { return state_; }
  bool has_active_write() const { return state_ == State::kWriteSubmitted; }
  bool has_builder() const { return state_ == State::kBuilding; }
  uint64_t active_kv_count() const { return builder_.kv_count(); }
  size_t committed_count() const { return committed_outputs_.size(); }

 private:
  Status StartBuilder(NoFDBBackgroundIO* io);
  Status SubmitActiveBuilder(NoFDBBackgroundIO* io);
  Status CompleteActiveWrite(NoFDBBackgroundIO* io);
  Status BuildPendingRuntimeIndex(
      std::shared_ptr<SSTableIndexCompressed>* index);
  void ClearCommittedOutputs();
  void ClearActiveState();
  Status ReleaseActiveLba();

  State state_ = State::kIdle;
  uint8_t output_level_ = 0;
  uint64_t lba_size_ = 0;
  uint64_t max_table_bytes_ = 0;
  NoFDBSSTableAllocator* allocator_ = nullptr;
  const Comparator* comparator_ = nullptr;
  NoFDBSSTableBuildContext builder_;
  NoFDBBackgroundIOHandle* active_io_ = nullptr;
  SSMetaData active_meta_;
  NoFDBSSTableWriteDescriptor active_desc_;
  std::pair<uint64_t, uint64_t> active_lba_range_{0, 0};
  bool active_lba_allocated_ = false;
  std::vector<NoFDBCompactionOutputRecord> committed_outputs_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_COMPACTION_OUTPUT_H
