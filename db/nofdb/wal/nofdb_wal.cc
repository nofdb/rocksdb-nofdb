#include "db/nofdb/wal/nofdb_wal.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>
#include <vector>
#include <iostream>

#include "db/nofdb/io/nof_recovery_io.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_wal_pipeline.h"
#include "db/nofdb/wal/nofdb_wal_record.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "port/port.h"
#include "util/coding.h"
#include "nofdb_wal.h"

namespace ROCKSDB_NAMESPACE {

namespace {

Status EnsureDMARecordBuffer(uint64_t size, uint64_t alignment,
                             void** buffer, uint64_t* capacity) {
  if (buffer == nullptr || capacity == nullptr || size == 0) {
    return Status::InvalidArgument("invalid NoFDB WAL recovery buffer");
  }
  if (*buffer != nullptr && *capacity >= size) {
    return Status::OK();
  }
  if (*buffer != nullptr) {
    spdk_dma_free(*buffer);
    *buffer = nullptr;
    *capacity = 0;
  }
  *buffer = spdk_dma_zmalloc(size, alignment, nullptr);
  if (*buffer == nullptr) {
    return Status::IOError("NoFDB WAL recovery DMA allocation failed");
  }
  *capacity = size;
  return Status::OK();
}

}  // namespace

NoFDBWAL::NoFDBWAL(const NOFLOG::DeviceInfo& info, const uint64_t min_lba,
                   const uint64_t max_lba, NoFClient* nof_client,
                   uint64_t thread_num, uint32_t version,
                   uint64_t wal_id, uint64_t wal_buffer_size)
    : _log(info, min_lba, max_lba),
      _lba_size(info.lba_size),
      _min_lba(min_lba),
      _buffsize(wal_buffer_size),
      _record_area_start_offset(NoFDBWALSegmentControlCodec::kControlBlockSize),
      _thread_num(thread_num),
      _generation(version),
      _wal_id(wal_id),
      _lock(nullptr),
      _nof_client(nof_client),
      _client_write_bytes(nullptr),
      _wal_write_bytes(nullptr),
      _clock(SystemClock::Default().get())
{
  if(NoFDBConfig::calculate_write_amplification){
    _client_write_bytes = (uint64_t*)malloc(_thread_num * sizeof(uint64_t));
    for(uint64_t i = 0; i < _thread_num; i++){
      _client_write_bytes[i] = 0;
    }
    if(nof_log_unlikely(_client_write_bytes == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for client write bytes");
    }
    _wal_write_bytes = (uint64_t*)malloc(_thread_num * sizeof(uint64_t));
    for(uint64_t i = 0; i < _thread_num; i++){
      _wal_write_bytes[i] = 0;
    }
    if(nof_log_unlikely(_wal_write_bytes == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL write bytes");
    }
  }
  _lock = new SpinLock;
}

NoFDBWAL::~NoFDBWAL() noexcept
{
  if(NoFDBConfig::calculate_write_amplification){
    free(_client_write_bytes);
    free(_wal_write_bytes);
  }
  delete _lock;
}

Status NoFDBWAL::WriteReplicatedRangeAndWait(uint64_t byte_offset,
                                             void* buffer, uint64_t size,
                                             NoFIOEngineSource source) {
  if (_nof_client == nullptr || buffer == nullptr || size == 0 ||
      size > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
    return Status::InvalidArgument("invalid NoFDB WAL local write range");
  }
  if (_nof_client->prepare_local_io(1) != 0) {
    return Status::IOError("NoFDB WAL prepare_local_io failed");
  }

  NoFSubmitCheckOp op;
  NoFIOHandle handle;
  int rc = _nof_client->submit_prepared_local_replicated_write(
      &op, byte_offset, static_cast<uint32_t>(size), buffer, &handle, source);
  if (rc != 0) {
    if (handle.impl != nullptr) {
      _nof_client->reap_prepared_local_io(&handle);
    }
    return Status::IOError("NoFDB WAL local write submit failed");
  }

  NoFIOCompletionStatus completion = NoFIOCompletionStatus::Invalid;
  for (;;) {
    _nof_client->poll_local_completions(0);
    completion = _nof_client->check_local_completion(handle);
    if (completion != NoFIOCompletionStatus::InProgress) {
      break;
    }
    port::AsmVolatilePause();
  }
  _nof_client->reap_prepared_local_io(&handle);
  if (completion != NoFIOCompletionStatus::Succeeded) {
    return Status::IOError("NoFDB WAL local write failed");
  }
  return Status::OK();
}

Status NoFDBWAL::ReplayUnordered(NoFDBMemtable* mem, SequenceNumber* seq) 
{
  NOFDB_LOG_INFO("INFO: WAL: Replaying unordered WAL\n");
  Status status = Status::OK();
  const uint64_t replay_end = std::min<uint64_t>(_buffsize,
                                                 append_lba_offset());
  if (replay_end <= _record_area_start_offset) {
    NOFDB_LOG_INFO("INFO: WAL: <EMPTY> unoredered replayed\n");
    return status;
  }
  WriteOptions wo;

  struct ReplayEntry {
    uint64_t sequence = 0;
    NoFDBForegroundOpType op_type = NoFDBForegroundOpType::kPut;
    std::string key;
    std::string value;
  };
  std::vector<ReplayEntry> entries;

  const uint64_t block_size = NoFDBConfig::wal_block_size;
  NoFDBRecoveryIO reader(_nof_client);
  status = reader.Prepare(1);
  if (!status.ok()) {
    return status;
  }
  void* record_buffer = nullptr;
  uint64_t record_buffer_capacity = 0;
  status = EnsureDMARecordBuffer(block_size, _lba_size, &record_buffer,
                                 &record_buffer_capacity);
  if (!status.ok()) {
    return status;
  }

  for (uint64_t offset = _record_area_start_offset;
       offset + nofdb_wal_record::kPointBatchRecordHeaderSize <= replay_end;) {
    status = reader.ReadRange(
        (_log.GetLbaMin() * _lba_size) + offset, record_buffer, block_size,
        NoFIOEngineSource::WAL);
    if (!status.ok()) {
      break;
    }
    nofdb_wal_record::PointBatchHeader header;
    status = nofdb_wal_record::DecodePointBatchHeaderPrefix(
        static_cast<const char*>(record_buffer), block_size,
        block_size, &header);
    if (!status.ok()) {
      offset += block_size;
      status = Status::OK();
      continue;
    }
    const uint64_t record_aligned_bytes =
        static_cast<uint64_t>(header.record_lba_count) * block_size;
    if (record_aligned_bytes == 0 ||
        record_aligned_bytes > replay_end - offset) {
      offset += block_size;
      continue;
    }
    if (header.wal_generation != _generation) {
      offset += record_aligned_bytes;
      continue;
    }

    status = EnsureDMARecordBuffer(record_aligned_bytes, _lba_size,
                                   &record_buffer, &record_buffer_capacity);
    if (!status.ok()) {
      break;
    }
    status = reader.ReadRange(
        (_log.GetLbaMin() * _lba_size) + offset, record_buffer,
        record_aligned_bytes, NoFIOEngineSource::WAL);
    if (!status.ok()) {
      break;
    }
    status = nofdb_wal_record::DecodePointBatchHeader(
        static_cast<const char*>(record_buffer), record_aligned_bytes,
        block_size, &header);
    if (!status.ok()) {
      offset += block_size;
      status = Status::OK();
      continue;
    }

    Slice record(static_cast<const char*>(record_buffer), header.record_bytes);
    uint64_t batch_offset = nofdb_wal_record::kPointBatchRecordHeaderSize;
    for (uint32_t i = 0; i < header.op_count; ++i) {
      nofdb_wal_record::PointOpView view;
      status =
          nofdb_wal_record::DecodePointBatchNext(record, &batch_offset, &view);
      if (!status.ok()) {
        if (record_buffer != nullptr) {
          spdk_dma_free(record_buffer);
          record_buffer = nullptr;
        }
        return status;
      }
      ReplayEntry entry;
      entry.sequence = view.sequence;
      entry.op_type = view.type;
      entry.key.assign(view.key.data(), view.key.size());
      entry.value.assign(view.value.data(), view.value.size());
      entries.push_back(std::move(entry));
    }
    if (batch_offset != header.record_bytes) {
      if (record_buffer != nullptr) {
        spdk_dma_free(record_buffer);
        record_buffer = nullptr;
      }
      return Status::Corruption("point WAL batch trailing bytes");
    }
    offset += record_aligned_bytes;
  }
  if (record_buffer != nullptr) {
    spdk_dma_free(record_buffer);
    record_buffer = nullptr;
  }
  if (!status.ok()) {
    return status;
  }

  std::sort(entries.begin(), entries.end(),
      [](const ReplayEntry& a, const ReplayEntry& b) {
        return a.sequence < b.sequence;
      });

  const size_t max_batch_records =
      std::max<uint64_t>(1, NoFDBConfig::foreground_queue_batch_max_records);
  std::vector<NoFDBPutRecord> apply_batch;
  apply_batch.reserve(std::min(max_batch_records, entries.size()));

  auto apply_pending = [&]() {
    if (apply_batch.empty()) {
      return Status::OK();
    }
    Status batch_status = mem->ApplyBatch(wo, apply_batch.data(),
                                          apply_batch.size());
    if (batch_status.ok()) {
      for (const auto& record : apply_batch) {
        if (record.sequence > *seq) {
          *seq = record.sequence;
        }
      }
    }
    apply_batch.clear();
    return batch_status;
  };

  for (const auto& entry : entries) {
    NoFDBPutRecord record;
    record.key = Slice(entry.key.data(), entry.key.size());
    record.value =
        entry.op_type == NoFDBForegroundOpType::kDelete
            ? Slice()
            : Slice(entry.value.data(), entry.value.size());
    record.sequence = entry.sequence;
    record.type = entry.op_type;
    apply_batch.push_back(record);
    if (apply_batch.size() >= max_batch_records) {
      status = apply_pending();
      if (!status.ok()) {
        break;
      }
    }
  }
  if (status.ok()) {
    status = apply_pending();
  }
  NOFDB_LOG_INFO("INFO: WAL: <NOT-EMPTY> Replayed unordered WAL\n");
  return status;
}

Status NoFDBWAL::BeginLocalReuse() {
  _lock->lock();
  this->MarkInactive();
  Status status =
      WriteSegmentControl(NoFDBWALSegmentState::kFree,
                          _record_area_start_offset);
  if (status.ok()) {
    status = FromStatus(_log.ResetAll());
  }
  _lock->unlock();
  return status;
}

Status NoFDBWAL::PrepareFreshResetWriteWindow(uint64_t progress_bytes,
                                              uint64_t max_window_bytes,
                                              void* buffer,
                                              uint64_t buffer_capacity,
                                              uint64_t* offset, uint32_t* len,
                                              bool* done_after_window) {
  if (buffer == nullptr || offset == nullptr || len == nullptr ||
      done_after_window == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL reset buffer");
  }
  if (_buffsize == 0 || max_window_bytes == 0 || buffer_capacity == 0) {
    return Status::InvalidArgument("NoFDB WAL reset window is empty");
  }
  if (progress_bytes > _buffsize ||
      progress_bytes % NoFDBConfig::wal_block_size != 0) {
    return Status::InvalidArgument("invalid NoFDB WAL reset progress");
  }
  if (progress_bytes == _buffsize) {
    *offset = _min_lba * _lba_size + progress_bytes;
    *len = 0;
    *done_after_window = true;
    return Status::OK();
  }

  const uint64_t remaining = _buffsize - progress_bytes;
  uint64_t window_len =
      std::min(remaining, std::min(max_window_bytes, buffer_capacity));
  window_len = std::min(
      window_len, static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()));
  window_len -= window_len % NoFDBConfig::wal_block_size;
  if (window_len == 0) {
    return Status::InvalidArgument("NoFDB WAL reset window is too small");
  }

  std::memset(buffer, 0, window_len);
  *offset = _min_lba * _lba_size + progress_bytes;
  *len = static_cast<uint32_t>(window_len);
  *done_after_window = progress_bytes + window_len == _buffsize;
  return Status::OK();
}

Status NoFDBWAL::ResetForFreshOpenDestructive(uint64_t max_window_bytes) {
  if (_nof_client == nullptr) {
    return Status::InvalidArgument("NoFDB WAL reset client is null");
  }
  if (max_window_bytes == 0 ||
      max_window_bytes > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) ||
      max_window_bytes % NoFDBConfig::wal_block_size != 0) {
    return Status::InvalidArgument("invalid NoFDB WAL fresh reset window");
  }

  NOFDB_LOG_DEBUG("DEBUG: WAL: fresh-open reset start\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif

  Status status = BeginLocalReuse();
  if (!status.ok()) {
    return status;
  }

  void* buffer = spdk_dma_zmalloc(max_window_bytes,
                                  NoFDBConfig::wal_block_size, nullptr);
  if (buffer == nullptr) {
    return Status::IOError("NoFDB WAL fresh reset DMA allocation failed");
  }

  if (_nof_client->prepare_local_io(1) != 0) {
    spdk_dma_free(buffer);
    return Status::IOError("NoFDB WAL fresh reset prepare_local_io failed");
  }

  NoFSubmitCheckOp op;
  NoFIOHandle handle;
  uint64_t progress = 0;
  while (progress < _buffsize) {
    uint64_t offset = 0;
    uint32_t len = 0;
    bool done_after_window = false;
    status = PrepareFreshResetWriteWindow(progress, max_window_bytes, buffer,
                                          max_window_bytes, &offset, &len,
                                          &done_after_window);
    if (!status.ok()) {
      break;
    }
    if (len == 0) {
      status = Status::Corruption("NoFDB WAL fresh reset made no progress");
      break;
    }

    handle.impl = nullptr;
    const int rc = _nof_client->submit_prepared_local_replicated_write(
        &op, offset, len, buffer, &handle, NoFIOEngineSource::WAL);
    if (rc != 0) {
      status = Status::IOError("NoFDB WAL fresh reset submit failed");
      break;
    }
    while (_nof_client->check_local_completion(handle) ==
           NoFIOCompletionStatus::InProgress) {
      _nof_client->poll_local_completions(0);
    }
    NoFIOCompletionStatus completion =
        _nof_client->check_local_completion(handle);
    _nof_client->reap_prepared_local_io(&handle);
    if (completion != NoFIOCompletionStatus::Succeeded) {
      status = Status::IOError("NoFDB WAL fresh reset I/O failed");
      break;
    }

    progress += len;
    if (done_after_window && progress != _buffsize) {
      status = Status::Corruption("NoFDB WAL fresh reset progress mismatch");
      break;
    }
  }

  if (_nof_client->finish_local_io_epoch() != 0 && status.ok()) {
    status = Status::IOError("NoFDB WAL fresh reset local I/O epoch not idle");
  }
  spdk_dma_free(buffer);

#ifdef NOFDB_ENABLE_DIAGNOSTICS
  reset_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  return status;
}

Status NoFDBWAL::RecoverGeneration(uint64_t generation) {
  Status status = Status::OK();
  _generation = generation;
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  NoFDBWALSegmentControl control;
  status = ReadSegmentControl(&control);
  if (!status.ok()) {
    return status;
  }
  if (control.segment_id != _wal_id) {
    return Status::Corruption("NoFDB WAL control segment id mismatch");
  }
  if (control.generation != generation) {
    return Status::Corruption("NoFDB WAL control generation mismatch");
  }
  if (control.state == static_cast<uint32_t>(NoFDBWALSegmentState::kFree)) {
    return Status::Corruption("NoFDB WAL metadata requires a free segment");
  }
  if (control.data_start_offset != _record_area_start_offset ||
      control.data_start_offset >= _buffsize) {
    return Status::Corruption("NoFDB WAL control data range is invalid");
  }
  _next_record_index = std::max<uint64_t>(1, control.next_record_index);
  const uint64_t scan_end = RecoverScanEndOffset(control);
  if (scan_end < control.data_start_offset || scan_end > _buffsize) {
    return Status::Corruption("NoFDB WAL control replay boundary invalid");
  }

  const uint64_t block_size = NoFDBConfig::wal_block_size;
  NoFDBRecoveryIO reader(_nof_client);
  status = reader.Prepare(1);
  if (!status.ok()) {
    return status;
  }
  void* record_buffer = nullptr;
  uint64_t record_buffer_capacity = 0;
  status = EnsureDMARecordBuffer(block_size, _lba_size, &record_buffer,
                                 &record_buffer_capacity);
  if (!status.ok()) {
    return status;
  }

  uint64_t max_valid_end = control.data_start_offset;
  for (uint64_t offset = control.data_start_offset;
       offset + nofdb_wal_record::kPointBatchRecordHeaderSize <=
       scan_end;) {
    status = reader.ReadRange(
        (_log.GetLbaMin() * _lba_size) + offset, record_buffer, block_size,
        NoFIOEngineSource::WAL);
    if (!status.ok()) {
      break;
    }
    nofdb_wal_record::PointBatchHeader header;
    Status decode_status = nofdb_wal_record::DecodePointBatchHeader(
        static_cast<const char*>(record_buffer), block_size,
        block_size, &header);
    if (!decode_status.ok()) {
      decode_status = nofdb_wal_record::DecodePointBatchHeaderPrefix(
          static_cast<const char*>(record_buffer), block_size, block_size,
          &header);
    }
    if (!decode_status.ok()) {
      offset += block_size;
      continue;
    }
    const uint64_t aligned_bytes =
        static_cast<uint64_t>(header.record_lba_count) * block_size;
    if (aligned_bytes == 0 || aligned_bytes > scan_end - offset) {
      offset += block_size;
      continue;
    }
    if (header.wal_generation == generation) {
      status = EnsureDMARecordBuffer(aligned_bytes, _lba_size, &record_buffer,
                                     &record_buffer_capacity);
      if (!status.ok()) {
        break;
      }
      status = reader.ReadRange(
          (_log.GetLbaMin() * _lba_size) + offset, record_buffer,
          aligned_bytes, NoFIOEngineSource::WAL);
      if (!status.ok()) {
        break;
      }
      decode_status = nofdb_wal_record::DecodePointBatchHeader(
          static_cast<const char*>(record_buffer), aligned_bytes, block_size,
          &header);
      if (decode_status.ok()) {
        max_valid_end = std::max(max_valid_end, offset + aligned_bytes);
        _next_record_index = std::max<uint64_t>(_next_record_index,
                                                header.record_index + 1);
      }
    }
    offset += aligned_bytes;
  }
  if (record_buffer != nullptr) {
    spdk_dma_free(record_buffer);
    record_buffer = nullptr;
  }
  if (!status.ok()) {
    return status;
  }

  status = FromStatus(
      _log.RecoverPointers(_log.GetLbaMin() + max_valid_end / _lba_size));
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  recovery_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  return status;
}

Status NoFDBWAL::Replay(NoFDBMemtable* mem, SequenceNumber* seq) 
{
  Status status = Status::OK();
  if (append_lba_offset() <= _record_area_start_offset) {
    return status;
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  status = ReplayUnordered(mem, seq);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  replay_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  return status;
}

Status NoFDBWAL::Close(uint64_t thread_id) 
{
  (void)thread_id;
  _lock->lock();
  Status status =
      WriteSegmentControl(NoFDBWALSegmentState::kSealed,
                          append_lba_offset());
  _lock->unlock();
  return status;
}

Status NoFDBWAL::ReadSegmentControl(NoFDBWALSegmentControl* control) {
  if (control == nullptr) {
    return Status::InvalidArgument("invalid NoFDB WAL control output");
  }
  void* buffer = spdk_dma_zmalloc(_record_area_start_offset, _lba_size,
                                  nullptr);
  if (buffer == nullptr) {
    return Status::IOError("NoFDB WAL control DMA allocation failed");
  }
  NoFDBRecoveryIO reader(_nof_client);
  Status status = reader.Prepare(1);
  if (status.ok()) {
    status = reader.ReadRange(_log.GetLbaMin() * _lba_size, buffer,
                              _record_area_start_offset,
                              NoFIOEngineSource::WAL);
  }
  if (status.ok()) {
    status = NoFDBWALSegmentControlCodec::Decode(
        static_cast<const char*>(buffer), _record_area_start_offset, control);
  }
  spdk_dma_free(buffer);
  return status;
}

Status NoFDBWAL::WriteSegmentControl(NoFDBWALSegmentState state,
                                     uint64_t durable_end_offset) {
  if (_record_area_start_offset == 0 ||
      _record_area_start_offset % _lba_size != 0 ||
      _record_area_start_offset >= _buffsize) {
    return Status::InvalidArgument("NoFDB WAL segment control range invalid");
  }
  if (durable_end_offset == 0) {
    durable_end_offset = _record_area_start_offset;
  }
  if (durable_end_offset < _record_area_start_offset ||
      durable_end_offset > _buffsize ||
      durable_end_offset % _lba_size != 0) {
    return Status::InvalidArgument("NoFDB WAL segment control end invalid");
  }

  void* buffer = spdk_dma_zmalloc(_record_area_start_offset, _lba_size,
                                  nullptr);
  if (buffer == nullptr) {
    return Status::IOError("NoFDB WAL control DMA allocation failed");
  }
  NoFDBWALSegmentControl control;
  control.state = static_cast<uint32_t>(state);
  control.segment_id = _wal_id;
  control.generation = _generation;
  control.data_start_offset = _record_area_start_offset;
  control.durable_end_offset = durable_end_offset;
  control.next_record_index = _next_record_index;
  Status status = NoFDBWALSegmentControlCodec::Encode(
      control, static_cast<char*>(buffer), _record_area_start_offset);
  if (status.ok()) {
    status = WriteReplicatedRangeAndWait(_log.GetLbaMin() * _lba_size, buffer,
                                         _record_area_start_offset,
                                         NoFIOEngineSource::WAL);
  }
  spdk_dma_free(buffer);
  return status;
}

uint64_t NoFDBWAL::RecoverScanEndOffset(
    const NoFDBWALSegmentControl& control) const {
  if (control.state == static_cast<uint32_t>(NoFDBWALSegmentState::kSealed)) {
    return control.durable_end_offset;
  }
  return _buffsize;
}

Status NoFDBWAL::MarkActiveAndSetGeneration(uint64_t generation) {
  _lock->lock();
  _generation = generation;
  _next_record_index = 1;
  _is_inactive = false;
  Status status = FromStatus(
      _log.RecoverPointers(_log.GetLbaMin() +
                           _record_area_start_offset / _lba_size));
  if (status.ok()) {
    status =
        WriteSegmentControl(NoFDBWALSegmentState::kActive,
                            _record_area_start_offset);
  }
  _lock->unlock();
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
