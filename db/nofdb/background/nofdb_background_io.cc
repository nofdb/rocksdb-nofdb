#include "db/nofdb/background/nofdb_background_io.h"

#include <cassert>

#include "db/nofdb/nofdb_config_default.h"

namespace ROCKSDB_NAMESPACE {

namespace {

size_t NoFDBBackgroundIODirectionIndex(NoFOpCode op_code) {
  return op_code == NoFOpCode::Read ? 1 : 0;
}

size_t NoFDBBackgroundIOSourceIndex(NoFIOEngineSource source) {
  const size_t index = static_cast<size_t>(source);
  if (index >= NoFDBBackgroundIOStats::kSourceCount) {
    return static_cast<size_t>(NoFIOEngineSource::Unknown);
  }
  return index;
}

NoFIOResult NoFDBBackgroundIOResultFromStatus(
    NoFIOCompletionStatus completion_status) {
  switch (completion_status) {
    case NoFIOCompletionStatus::Succeeded:
      return NoFOpAck::Succeeded;
    case NoFIOCompletionStatus::Canceled:
      return NoFOpAck::Canceled;
    case NoFIOCompletionStatus::Failed:
    case NoFIOCompletionStatus::Invalid:
    case NoFIOCompletionStatus::InProgress:
    default:
      return NoFOpAck::Failed;
  }
}

size_t NoFDBBackgroundIOBufferClassIndex(
    NoFDBBackgroundIOBufferClass buffer_class) {
  const size_t index = static_cast<size_t>(buffer_class);
  assert(index < static_cast<size_t>(NoFDBBackgroundIOBufferClass::kCount));
  return index;
}

const char* NoFDBBackgroundIOBufferClassName(
    NoFDBBackgroundIOBufferClass buffer_class) {
  switch (buffer_class) {
    case NoFDBBackgroundIOBufferClass::kReadWindow:
      return "read-window";
    case NoFDBBackgroundIOBufferClass::kOutputSST:
      return "output-SST";
    case NoFDBBackgroundIOBufferClass::kCount:
    default:
      return "invalid";
  }
}

uint64_t NoFDBBackgroundIOBufferSize(
    const NoFDBBackgroundIOConfig& config,
    NoFDBBackgroundIOBufferClass buffer_class) {
  switch (buffer_class) {
    case NoFDBBackgroundIOBufferClass::kReadWindow:
      return config.read_window_dma_buffer_size;
    case NoFDBBackgroundIOBufferClass::kOutputSST:
      return config.output_sstable_dma_buffer_size;
    case NoFDBBackgroundIOBufferClass::kCount:
    default:
      return 0;
  }
}

uint32_t NoFDBBackgroundIOSourceBudget(NoFOpCode op_code,
                                       NoFIOEngineSource source) {
  switch (source) {
    case NoFIOEngineSource::Flush:
      return NoFDBConfig::background_flush_io_qd;
    case NoFIOEngineSource::Compaction:
      return op_code == NoFOpCode::Read
                 ? NoFDBConfig::background_compaction_read_io_qd
                 : NoFDBConfig::background_compaction_write_io_qd;
    case NoFIOEngineSource::Metadata:
      return NoFDBConfig::background_metadata_io_qd;
    case NoFIOEngineSource::WAL:
    case NoFIOEngineSource::User:
    case NoFIOEngineSource::Other:
    case NoFIOEngineSource::Unknown:
    case NoFIOEngineSource::Count:
    default:
      return NoFDBConfig::background_total_io_qd;
  }
}

uint64_t NoFDBBackgroundIOTotalInflight(
    const NoFDBBackgroundIOStats& stats) {
  uint64_t total = 0;
  for (const auto& direction : stats.counters) {
    for (const auto& counter : direction) {
      total += counter.in_flight_ops;
    }
  }
  return total;
}

}  // namespace

Status NoFDBBackgroundIOConfig::Validate() const {
  if (io_pool_capacity == 0) {
    return Status::InvalidArgument("NoFDB background I/O pool is empty");
  }
  if (read_window_dma_buffer_count == 0) {
    return Status::InvalidArgument(
        "NoFDB background read-window DMA pool is empty");
  }
  if (output_sstable_dma_buffer_count == 0) {
    return Status::InvalidArgument(
        "NoFDB background output-SST DMA pool is empty");
  }
  if (read_window_dma_buffer_size == 0 ||
      output_sstable_dma_buffer_size == 0 || dma_buffer_alignment == 0) {
    return Status::InvalidArgument(
        "NoFDB background split DMA config is invalid");
  }
  if (read_window_dma_buffer_size % dma_buffer_alignment != 0 ||
      output_sstable_dma_buffer_size % dma_buffer_alignment != 0) {
    return Status::InvalidArgument(
        "NoFDB background DMA size must be alignment multiple");
  }
  return Status::OK();
}

NoFDBBackgroundIO::NoFDBBackgroundIO(
    uint8_t nofdb_node_id, const NoFDBBackgroundIOConfig& config)
    : nofdb_node_id_(nofdb_node_id),
      config_(config),
      nof_client_(nofdb_node_id, true) {}

NoFDBBackgroundIO::~NoFDBBackgroundIO() { Cleanup(); }

Status NoFDBBackgroundIO::Prepare() {
  if (prepared_) {
    return Status::OK();
  }

  Status s = config_.Validate();
  if (!s.ok()) {
    return s;
  }

  owner_thread_ = std::this_thread::get_id();
  owner_thread_set_ = true;

  handles_.resize(config_.io_pool_capacity);
  free_handle_indices_.clear();
  free_handle_indices_.reserve(config_.io_pool_capacity);
  for (uint32_t i = 0; i < config_.io_pool_capacity; ++i) {
    handles_[i].slot_index_ = i;
    handles_[i].state_ = NoFDBBackgroundIOHandle::State::kFree;
    free_handle_indices_.push_back(config_.io_pool_capacity - 1 - i);
  }

  s = PrepareDmaPool(NoFDBBackgroundIOBufferClass::kReadWindow,
                     config_.read_window_dma_buffer_count,
                     config_.read_window_dma_buffer_size);
  if (!s.ok()) {
    Cleanup();
    return s;
  }
  s = PrepareDmaPool(NoFDBBackgroundIOBufferClass::kOutputSST,
                     config_.output_sstable_dma_buffer_count,
                     config_.output_sstable_dma_buffer_size);
  if (!s.ok()) {
    Cleanup();
    return s;
  }

  if (nof_client_.prepare_local_io(config_.io_pool_capacity) != 0) {
    Cleanup();
    return Status::IOError("NoFDB background prepare_local_io failed");
  }

  prepared_ = true;
  return Status::OK();
}

void NoFDBBackgroundIO::Cleanup() {
  if (!owner_thread_set_) {
    return;
  }
  AssertOwnerThread();

  if (prepared_) {
    nof_client_.finish_local_io_epoch();
    prepared_ = false;
  }

  for (auto& handle : handles_) {
    handle.nof_handle_.impl = nullptr;
    handle.active_buffer_ = nullptr;
    handle.buffer_ = nullptr;
    handle.buffer_capacity_ = 0;
    handle.dma_buffer_index_ = NoFDBBackgroundIOHandle::kInvalidIndex;
    handle.buffer_class_ = NoFDBBackgroundIOBufferClass::kReadWindow;
    handle.state_ = NoFDBBackgroundIOHandle::State::kFree;
  }
  handles_.clear();
  free_handle_indices_.clear();

  for (DmaPool& pool : dma_pools_) {
    CleanupDmaPool(&pool);
  }
  owner_thread_set_ = false;
}

Status NoFDBBackgroundIO::PrepareDmaPool(
    NoFDBBackgroundIOBufferClass buffer_class, uint32_t count,
    uint64_t size) {
  const size_t class_index = NoFDBBackgroundIOBufferClassIndex(buffer_class);
  DmaPool& pool = dma_pools_[class_index];
  pool.buffers.resize(count);
  pool.free_indices.clear();
  pool.free_indices.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    void* buffer =
        spdk_dma_zmalloc(size, config_.dma_buffer_alignment, nullptr);
    if (buffer == nullptr) {
      CleanupDmaPool(&pool);
      return Status::IOError("NoFDB background DMA allocation failed");
    }
    pool.buffers[i].data = buffer;
    pool.buffers[i].capacity = size;
    pool.buffers[i].in_use = false;
    pool.free_indices.push_back(count - 1 - i);
  }
  return Status::OK();
}

void NoFDBBackgroundIO::CleanupDmaPool(DmaPool* pool) {
  if (pool == nullptr) {
    return;
  }
  for (auto& buffer : pool->buffers) {
    if (buffer.data != nullptr) {
      spdk_dma_free(buffer.data);
      buffer.data = nullptr;
    }
    buffer.capacity = 0;
    buffer.in_use = false;
  }
  pool->buffers.clear();
  pool->free_indices.clear();
}

Status NoFDBBackgroundIO::AllocateDmaBuffer(
    NoFDBBackgroundIOBufferClass buffer_class, uint64_t min_buffer_size,
    uint32_t* index) {
  if (index == nullptr) {
    return Status::InvalidArgument("NoFDB background DMA output is null");
  }
  *index = NoFDBBackgroundIOHandle::kInvalidIndex;
  if (min_buffer_size == 0) {
    return Status::OK();
  }
  const uint64_t buffer_size =
      NoFDBBackgroundIOBufferSize(config_, buffer_class);
  if (min_buffer_size > buffer_size) {
    return Status::InvalidArgument(
        "NoFDB background requested DMA buffer is too large for class");
  }
  DmaPool& pool = dma_pools_[NoFDBBackgroundIOBufferClassIndex(buffer_class)];
  if (pool.free_indices.empty()) {
    return Status::Busy(NoFDBBackgroundIOBufferClassName(buffer_class),
                        " DMA pool exhausted");
  }
  const uint32_t candidate = pool.free_indices.back();
  pool.free_indices.pop_back();
  pool.buffers[candidate].in_use = true;
  *index = candidate;
  return Status::OK();
}

void NoFDBBackgroundIO::ReleaseDmaBuffer(
    NoFDBBackgroundIOBufferClass buffer_class, uint32_t index) {
  if (index == NoFDBBackgroundIOHandle::kInvalidIndex) {
    return;
  }
  DmaPool& pool = dma_pools_[NoFDBBackgroundIOBufferClassIndex(buffer_class)];
  assert(index < pool.buffers.size());
  DmaBuffer& buffer = pool.buffers[index];
  assert(buffer.in_use);
  buffer.in_use = false;
  pool.free_indices.push_back(index);
}

Status NoFDBBackgroundIO::AllocateReadWindowIO(
    uint64_t min_buffer_size, NoFDBBackgroundIOHandle** handle) {
  return AllocateIO(NoFDBBackgroundIOBufferClass::kReadWindow,
                    min_buffer_size, handle);
}

Status NoFDBBackgroundIO::AllocateOutputSSTIO(
    uint64_t min_buffer_size, NoFDBBackgroundIOHandle** handle) {
  return AllocateIO(NoFDBBackgroundIOBufferClass::kOutputSST,
                    min_buffer_size, handle);
}

Status NoFDBBackgroundIO::AllocateIO(
    NoFDBBackgroundIOBufferClass buffer_class, uint64_t min_buffer_size,
    NoFDBBackgroundIOHandle** handle) {
  if (handle == nullptr) {
    return Status::InvalidArgument("NoFDB background I/O output is null");
  }
  *handle = nullptr;
  if (!prepared_) {
    return Status::InvalidArgument("NoFDB background I/O is not prepared");
  }
  AssertOwnerThread();

  if (free_handle_indices_.empty()) {
    return Status::Busy("NoFDB background I/O pool exhausted");
  }

  uint32_t dma_index = NoFDBBackgroundIOHandle::kInvalidIndex;
  Status s = AllocateDmaBuffer(buffer_class, min_buffer_size, &dma_index);
  if (!s.ok()) {
    return s;
  }

  const uint32_t handle_index = free_handle_indices_.back();
  free_handle_indices_.pop_back();
  NoFDBBackgroundIOHandle& slot = handles_[handle_index];
  slot.state_ = NoFDBBackgroundIOHandle::State::kAllocated;
  slot.nof_handle_.impl = nullptr;
  slot.active_buffer_ = nullptr;
  slot.len_ = 0;
  slot.op_code_ = NoFOpCode::Write;
  slot.source_ = NoFIOEngineSource::Unknown;
  slot.dma_buffer_index_ = dma_index;
  slot.buffer_class_ = buffer_class;
  if (dma_index != NoFDBBackgroundIOHandle::kInvalidIndex) {
    DmaPool& pool =
        dma_pools_[NoFDBBackgroundIOBufferClassIndex(buffer_class)];
    slot.buffer_ = pool.buffers[dma_index].data;
    slot.buffer_capacity_ = pool.buffers[dma_index].capacity;
  } else {
    slot.buffer_ = nullptr;
    slot.buffer_capacity_ = 0;
  }
  *handle = &slot;
  return Status::OK();
}

Status NoFDBBackgroundIO::SubmitRead(NoFDBBackgroundIOHandle* handle,
                                     uint64_t offset, uint32_t len,
                                     NoFIOEngineSource source) {
  if (handle == nullptr || handle->buffer_ == nullptr) {
    return Status::InvalidArgument("NoFDB background read buffer is null");
  }
  return SubmitRead(handle, offset, len, handle->buffer_, source);
}

Status NoFDBBackgroundIO::SubmitRead(NoFDBBackgroundIOHandle* handle,
                                     uint64_t offset, uint32_t len,
                                     void* buffer,
                                     NoFIOEngineSource source) {
  return Submit(handle, NoFOpCode::Read, offset, len, buffer, source);
}

Status NoFDBBackgroundIO::SubmitWrite(NoFDBBackgroundIOHandle* handle,
                                      uint64_t offset, uint32_t len,
                                      NoFIOEngineSource source) {
  if (handle == nullptr || handle->buffer_ == nullptr) {
    return Status::InvalidArgument("NoFDB background write buffer is null");
  }
  return SubmitWrite(handle, offset, len, handle->buffer_, source);
}

Status NoFDBBackgroundIO::SubmitWrite(NoFDBBackgroundIOHandle* handle,
                                      uint64_t offset, uint32_t len,
                                      void* buffer,
                                      NoFIOEngineSource source) {
  return Submit(handle, NoFOpCode::Write, offset, len, buffer, source);
}

Status NoFDBBackgroundIO::Submit(NoFDBBackgroundIOHandle* handle,
                                 NoFOpCode op_code, uint64_t offset,
                                 uint32_t len, void* buffer,
                                 NoFIOEngineSource source) {
  if (!prepared_) {
    return Status::InvalidArgument("NoFDB background I/O is not prepared");
  }
  AssertOwnerThread();
  if (handle == nullptr || handle->slot_index_ >= handles_.size()) {
    return Status::InvalidArgument("invalid NoFDB background I/O handle");
  }
  if (handle->state_ != NoFDBBackgroundIOHandle::State::kAllocated) {
    return Status::InvalidArgument("NoFDB background I/O handle is not ready");
  }
  if (len == 0 || buffer == nullptr) {
    return Status::InvalidArgument("invalid NoFDB background I/O request");
  }
  if (buffer == handle->buffer_ && len > handle->buffer_capacity_) {
    return Status::InvalidArgument(
        "NoFDB background pooled DMA buffer is too small");
  }
  if (handle->nof_handle_.impl != nullptr) {
    return Status::InvalidArgument("NoFDB background NoF handle is active");
  }

  Status budget_status = CheckSubmitBudget(op_code, source);
  if (!budget_status.ok()) {
    return budget_status;
  }

  int rc = 0;
  if (op_code == NoFOpCode::Read) {
    rc = nof_client_.submit_prepared_local_read(
        &handle->op_, offset, len, buffer, &handle->nof_handle_, source);
  } else {
    rc = nof_client_.submit_prepared_local_replicated_write(
        &handle->op_, offset, len, buffer, &handle->nof_handle_, source);
  }
  if (rc != 0) {
    return Status::IOError("NoFDB background local I/O submit failed");
  }

  handle->active_buffer_ = buffer;
  handle->len_ = len;
  handle->op_code_ = op_code;
  handle->source_ = source;
  handle->state_ = NoFDBBackgroundIOHandle::State::kSubmitted;
  RecordSubmit(op_code, source, len);
  return Status::OK();
}

void NoFDBBackgroundIO::SetCompactionSubmissionEnabled(bool enabled) {
  if (!prepared_) {
    compaction_submission_enabled_ = enabled;
    return;
  }
  AssertOwnerThread();
  compaction_submission_enabled_ = enabled;
}

Status NoFDBBackgroundIO::CheckSubmitBudget(NoFOpCode op_code,
                                            NoFIOEngineSource source) {
  const size_t direction = NoFDBBackgroundIODirectionIndex(op_code);
  const size_t source_index = NoFDBBackgroundIOSourceIndex(source);
  if (source == NoFIOEngineSource::Compaction &&
      !compaction_submission_enabled_) {
    RecordBusy(op_code, source);
    return Status::Busy("NoFDB compaction I/O submission is gated by flush");
  }
  const uint32_t source_budget =
      NoFDBBackgroundIOSourceBudget(op_code, source);
  const NoFDBBackgroundIOCounter& source_counter =
      stats_.counters[direction][source_index];
  if (source_budget > 0 && source_counter.in_flight_ops >= source_budget) {
    RecordBusy(op_code, source);
    return Status::Busy("NoFDB background source I/O budget exhausted");
  }
  if (NoFDBBackgroundIOTotalInflight(stats_) >=
      NoFDBConfig::background_total_io_qd) {
    RecordBusy(op_code, source);
    return Status::Busy("NoFDB background total I/O budget exhausted");
  }
  return Status::OK();
}

uint32_t NoFDBBackgroundIO::Poll(uint32_t budget) {
  if (!prepared_) {
    return 0;
  }
  AssertOwnerThread();
  return nof_client_.poll_local_completions(budget);
}

Status NoFDBBackgroundIO::CheckDone(
    NoFDBBackgroundIOHandle* handle,
    NoFIOCompletionStatus* completion_status) {
  if (completion_status == nullptr) {
    return Status::InvalidArgument("NoFDB background completion output null");
  }
  *completion_status = NoFIOCompletionStatus::Invalid;
  if (!prepared_) {
    return Status::InvalidArgument("NoFDB background I/O is not prepared");
  }
  AssertOwnerThread();
  if (handle == nullptr || handle->slot_index_ >= handles_.size()) {
    return Status::InvalidArgument("invalid NoFDB background I/O handle");
  }
  if (handle->state_ != NoFDBBackgroundIOHandle::State::kSubmitted &&
      handle->state_ != NoFDBBackgroundIOHandle::State::kCompleted) {
    return Status::InvalidArgument("NoFDB background I/O is not submitted");
  }

  *completion_status =
      nof_client_.check_local_completion(handle->nof_handle_);
  if (*completion_status != NoFIOCompletionStatus::InProgress) {
    handle->state_ = NoFDBBackgroundIOHandle::State::kCompleted;
  }
  return Status::OK();
}

Status NoFDBBackgroundIO::Reap(NoFDBBackgroundIOHandle* handle,
                               NoFIOResult* result) {
  if (result != nullptr) {
    *result = NoFOpAck::Failed;
  }
  NoFIOCompletionStatus completion_status = NoFIOCompletionStatus::Invalid;
  Status s = CheckDone(handle, &completion_status);
  if (!s.ok()) {
    return s;
  }
  if (completion_status == NoFIOCompletionStatus::InProgress) {
    return Status::Busy("NoFDB background I/O is in progress");
  }

  const NoFIOResult io_result =
      NoFDBBackgroundIOResultFromStatus(completion_status);
  nof_client_.reap_prepared_local_io(&handle->nof_handle_);
  RecordComplete(handle->op_code_, handle->source_, handle->len_, io_result);

  handle->state_ = NoFDBBackgroundIOHandle::State::kAllocated;
  handle->active_buffer_ = nullptr;
  handle->len_ = 0;
  if (result != nullptr) {
    *result = io_result;
  }
  if (io_result != NoFOpAck::Succeeded) {
    return Status::IOError("NoFDB background I/O failed");
  }
  return Status::OK();
}

Status NoFDBBackgroundIO::ReleaseIO(NoFDBBackgroundIOHandle* handle) {
  if (handle == nullptr || handle->slot_index_ >= handles_.size()) {
    return Status::InvalidArgument("invalid NoFDB background I/O handle");
  }
  AssertOwnerThread();
  if (handle->state_ == NoFDBBackgroundIOHandle::State::kSubmitted ||
      handle->state_ == NoFDBBackgroundIOHandle::State::kCompleted) {
    return Status::Busy("NoFDB background I/O must be reaped first");
  }
  if (handle->state_ == NoFDBBackgroundIOHandle::State::kFree) {
    return Status::InvalidArgument("NoFDB background I/O is already free");
  }

  ReleaseDmaBuffer(handle->buffer_class_, handle->dma_buffer_index_);
  handle->nof_handle_.impl = nullptr;
  handle->buffer_ = nullptr;
  handle->active_buffer_ = nullptr;
  handle->buffer_capacity_ = 0;
  handle->dma_buffer_index_ = NoFDBBackgroundIOHandle::kInvalidIndex;
  handle->buffer_class_ = NoFDBBackgroundIOBufferClass::kReadWindow;
  handle->len_ = 0;
  handle->source_ = NoFIOEngineSource::Unknown;
  handle->state_ = NoFDBBackgroundIOHandle::State::kFree;
  ++handle->generation_;
  free_handle_indices_.push_back(handle->slot_index_);
  return Status::OK();
}

void NoFDBBackgroundIO::RecordSubmit(NoFOpCode op_code,
                                     NoFIOEngineSource source,
                                     uint32_t len) {
  NoFDBBackgroundIOCounter& counter =
      stats_.counters[NoFDBBackgroundIODirectionIndex(op_code)]
                     [NoFDBBackgroundIOSourceIndex(source)];
  ++counter.submitted_ops;
  counter.submitted_bytes += len;
  ++counter.in_flight_ops;
  counter.in_flight_bytes += len;
}

void NoFDBBackgroundIO::RecordComplete(NoFOpCode op_code,
                                       NoFIOEngineSource source, uint32_t len,
                                       NoFIOResult result) {
  NoFDBBackgroundIOCounter& counter =
      stats_.counters[NoFDBBackgroundIODirectionIndex(op_code)]
                     [NoFDBBackgroundIOSourceIndex(source)];
  ++counter.completed_ops;
  counter.completed_bytes += len;
  if (counter.in_flight_ops > 0) {
    --counter.in_flight_ops;
  }
  if (counter.in_flight_bytes >= len) {
    counter.in_flight_bytes -= len;
  } else {
    counter.in_flight_bytes = 0;
  }
  if (result != NoFOpAck::Succeeded) {
    ++counter.failed_ops;
  }
}

void NoFDBBackgroundIO::RecordBusy(NoFOpCode op_code,
                                   NoFIOEngineSource source) {
  NoFDBBackgroundIOCounter& counter =
      stats_.counters[NoFDBBackgroundIODirectionIndex(op_code)]
                     [NoFDBBackgroundIOSourceIndex(source)];
  ++counter.busy_count;
}

void NoFDBBackgroundIO::AssertOwnerThread() const {
#ifndef NDEBUG
  if (owner_thread_set_) {
    assert(owner_thread_ == std::this_thread::get_id());
  }
#endif
}

}  // namespace ROCKSDB_NAMESPACE
