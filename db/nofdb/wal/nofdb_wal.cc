#include "db/nofdb/wal/nofdb_wal.h"

#include <algorithm>
#include <utility>
#include <vector>
#include <iostream>

#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/wal/nofdb_committer.h"
#include "db/nofdb/wal/nofdb_wal_pipeline.h"
#include "db/nofdb/wal/nofdb_wal_record.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "db/write_batch_internal.h"

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/write_batch.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "nofdb_wal.h"

//#define WITHOUT_DERFER
#define SYNC_OPTIMISATION

namespace ROCKSDB_NAMESPACE {

NoFDBWAL::NoFDBWAL(const NOFLOG::DeviceInfo& info, const uint64_t min_lba,
                   const uint64_t max_lba, const bool use_buffer,
                   NoFClient* nof_client, uint64_t thread_num, uint32_t version,
                   NOFLOG::NOFLogBuffer* buffers, uint64_t wal_id, uint64_t wal_buffer_size, NOFRdmaControlBlock* rdma_block)
    : _log(nof_client, info, min_lba, max_lba),
      _committer(&_log, info, false),
      _lba_size(info.lba_size),
      _buffered(use_buffer),
      _buffsize(wal_buffer_size),
      _buffers(nullptr),
      _buff_pos(nullptr),
      _clock(SystemClock::Default().get()),
      _thread_num(thread_num),
      _buffer_completions(nullptr),
      _version(version),
      _wal_id(wal_id),
      _lock(nullptr),
      _nof_client(nof_client),
      _min_lba(min_lba),
      _rdma_block(rdma_block),
      _client_write_bytes(nullptr),
      _wal_write_bytes(nullptr)
{
  if(_buffered) {
    _buffers = buffers;
    if(nof_log_unlikely(_buffers == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL buffers");
    }
    _buff_pos = (size_t*)malloc(_thread_num * sizeof(size_t));
    if(nof_log_unlikely(_buff_pos == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL buffer positions");
    }
    _buff_choose = (uint64_t*)malloc(_thread_num * sizeof(uint64_t));
    if(nof_log_unlikely(_buff_choose == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL buffer choose");
    }
    _buffer_completions = (WalOperationCompletion***)malloc(sizeof(WalOperationCompletion**) * _thread_num);
    if(nof_log_unlikely(_buffer_completions == nullptr)){
      NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL buffer completions");
    }
    for(uint64_t i = 0; i < _thread_num; i++){
      _buffer_completions[i] = (WalOperationCompletion**)malloc(sizeof(WalOperationCompletion*) * NoFDBConfig::wal_buffers_log_num);
      if(nof_log_unlikely(_buffer_completions[i] == nullptr)){
        NOFDB_LOG_ERROR("NoFDBWAL: Failed to allocate memory for WAL buffer completions %d", i);
      }
      for(uint64_t j = 0; j < NoFDBConfig::wal_buffers_log_num; j++){
        _buffer_completions[i][j] = new WalOperationCompletion;
        _buffer_completions[i][j]->status = 0;
        _buffer_completions[i][j]->rdma_block = this->_rdma_block;
        uint64_t offset_base = this->GetBufferAddr(i, j, 0, &_buffer_completions[i][j]->buffer_addr);
        _buffer_completions[i][j]->error_code = 0;
        _buffer_completions[i][j]->offset_base = offset_base;
      }
      _buff_pos[i] = KHeaderWAL;
      _buff_choose[i] = 0;
    }
  }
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
  _end_flag = spdk_dma_zmalloc(this->_buffsize, this->_buffsize, nullptr);
}

NoFDBWAL::~NoFDBWAL() 
{
  if (_buffered) {
    for(uint64_t i = 0; i < _thread_num; i++){
      for(uint64_t j = 0; j < NoFDBConfig::wal_buffers_log_num; j++){
        delete _buffer_completions[i][j];
      }
      free(_buffer_completions[i]);
    }
    free(_buffer_completions);
    free(_buff_choose);
    free(_buff_pos);
  }
  if(NoFDBConfig::calculate_write_amplification){
    free(_client_write_bytes);
    free(_wal_write_bytes);
  }
  delete _lock;
  free(_end_flag);
}

Status NoFDBWAL::EncodeAppend(uint64_t thread_id) 
{
  Status status = Status::OK();
  void* buffer_addr = nullptr;
  uint64_t offset_base = this->GetBufferAddr(thread_id, _buff_choose[thread_id], 0, &buffer_addr);
  uint64_t space_needed = _buffsize;
  this->SetAsync(thread_id, _buff_choose[thread_id]);
  EncodeFixed32((char*)buffer_addr + 2, this->_version);
  EncodeFixed64((char*)buffer_addr + 2 + 4 + 4, _buff_pos[thread_id] - KHeaderWAL);
  uint32_t crc = crc32c::Value((char*)buffer_addr + KHeaderWAL, _buff_pos[thread_id] - KHeaderWAL);
  crc = crc32c::Mask(crc);
  EncodeFixed32((char*)buffer_addr + 2 + 4, crc);
  this->_rdma_block->SendBuffer(buffer_addr, this->_buffsize, offset_base, thread_id);
  this->_buffer_completions[thread_id][this->_buff_choose[thread_id]]->status = 1;
  if(NoFDBConfig::calculate_write_amplification){
    this->_wal_write_bytes[thread_id] = this->_wal_write_bytes[thread_id] + space_needed;
  }
  status = SubmitAppend(Slice((char*)buffer_addr, space_needed), true, this->_buffer_completions[thread_id][this->_buff_choose[thread_id]]);
  return status;
}

Status NoFDBWAL::DirectAppend(const Slice& data, bool alligned) 
{
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
#ifdef SYNC_OPTIMISATION
  _lock->lock();
  NOFLOG::LogOperationCompletion* completion = new NOFLOG::LogOperationCompletion;
  completion->finished = false;
  completion->error_code = 0;
  Status status = FromStatus(_log.WALAsyncAppend(data.data(), data.size(), nullptr, alligned, NOFLOG::LogCompleteFunction, (void*)completion));
  _lock->unlock();
  if (!status.ok()) {
    delete completion;
    return status;
  }
  while(!completion->finished.load(std::memory_order_acquire)){
  }
  delete completion;
#else
  _lock->lock();
  Status status = FromStatus(_log.Append(data.data(), data.size(), nullptr, alligned));
  _lock->unlock();
#endif
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t elapsed = _clock->NowMicros() - before;
  submit_sync_append_perf_counter_.AddTiming(elapsed);
  NoFDBDiagnosticsRecordStage("wal_submit_sync_us", elapsed);
#endif
  return status;
}

Status NoFDBWAL::SubmitAppend(const Slice& data, bool alligned, WalOperationCompletion* ctx) 
{
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  _lock->lock();
  Status status = FromStatus(_log.WALAsyncAppend(data.data(), data.size(), nullptr, alligned, WalCompletionFunction, (void*)ctx));
  _lock->unlock();
  if (!status.ok()) {
    ctx->status = 2;
    return status;
  }
#ifdef WITHOUT_DERFER
  while(ctx->status != 2){
    continue;
  }
#endif
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t elapsed = _clock->NowMicros() - before;
  submit_async_append_perf_counter_.AddTiming(elapsed);
  NoFDBDiagnosticsRecordStage("wal_submit_async_us", elapsed);
#endif
  return status;
}

Status NoFDBWAL::BufferedFlush(uint64_t thread_id) 
{
  Status status = Status::OK();
  status = EncodeAppend(thread_id);
  return status;
}

Status NoFDBWAL::DataSync(uint64_t thread_id) 
{
  Status status = Status::OK();
  if (_buffered && _buff_pos[thread_id] > KHeaderWAL) {
    status = BufferedFlush(thread_id);
  }
  return status;
}

Status NoFDBWAL::Sync() {
  Status status = Status::OK();
  if (!_buffered) {
    return status;
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  for(uint64_t i = 0; i < _thread_num; i++){
    if(!_is_inactive){
      status = DataSync(i);
      if (!status.ok()) {
        return status;
      }
    }
    for(uint64_t j = 0; j < NoFDBConfig::wal_buffers_log_num; j++){
      if(this->_buffer_completions[i][j]->status == 1){
        usleep(1000);
        j--;
      }
    }
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  sync_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  return status;
}

Status NoFDBWAL::BufferedAppend(const Slice& data, uint64_t thread_id, uint64_t sequence_nr) 
{
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  Status status = Status::OK();
  size_t sizeleft = _buffsize - _buff_pos[thread_id];
  void* buffer_addr;
  uint64_t offset_base = this->GetBufferAddr(thread_id, _buff_choose[thread_id], _buff_pos[thread_id], &buffer_addr);

  size_t sizeneeded = data.size() + KHeaderEntry;

  if (sizeneeded < sizeleft) {
    EncodeFixed64((char*)buffer_addr, data.size());
    EncodeFixed64((char*)buffer_addr + 8, sequence_nr);
    memcpy((char*)buffer_addr + KHeaderEntry, data.data(), data.size());
    _buff_pos[thread_id] += KHeaderEntry + data.size();
    offset_base = this->GetBufferAddr(thread_id, _buff_choose[thread_id], 0, &buffer_addr);
    EncodeFixed64((char*)buffer_addr + 2 + 4 + 4, _buff_pos[thread_id] - KHeaderWAL);
    this->_rdma_block->SendBuffer(buffer_addr, this->_buffsize, offset_base, thread_id);
  } else {
    if (_buff_pos[thread_id] > KHeaderWAL) {
      status = DataSync(thread_id);
      if (!status.ok()) {
        return status;
      }
      while(!FindeBuffer(thread_id)){
        continue;
      }
      sizeleft = _buffsize - _buff_pos[thread_id];
      offset_base = this->GetBufferAddr(thread_id, _buff_choose[thread_id], _buff_pos[thread_id], &buffer_addr);
    }
    if (sizeneeded < sizeleft) {
      EncodeFixed64((char*)buffer_addr, data.size());
      EncodeFixed64((char*)buffer_addr + 8, sequence_nr);
      memcpy((char*)buffer_addr + KHeaderEntry, data.data(), data.size());
      _buff_pos[thread_id] += KHeaderEntry + data.size();
      offset_base = this->GetBufferAddr(thread_id, _buff_choose[thread_id], 0, &buffer_addr);
      EncodeFixed64((char*)buffer_addr + 2 + 4 + 4, _buff_pos[thread_id] - KHeaderWAL);
      this->_rdma_block->SendBuffer(buffer_addr, this->_buffsize, offset_base, thread_id);
    } else {
      size_t space_needed;
      char* commit_to_char_array_buffer;
      space_needed = KHeaderWAL + KHeaderEntry + data.size();
      commit_to_char_array_buffer = (char*)spdk_dma_zmalloc(space_needed, this->_buffsize, nullptr);
      EncodeFixed16(commit_to_char_array_buffer, 0xff);
      EncodeFixed32(commit_to_char_array_buffer + 2, this->_version);
      EncodeFixed64(commit_to_char_array_buffer + 2 + 4 + 4, data.size() + KHeaderEntry);
      EncodeFixed64(commit_to_char_array_buffer + KHeaderWAL, data.size());
      EncodeFixed64(commit_to_char_array_buffer + KHeaderWAL + 8, sequence_nr);
      memcpy(commit_to_char_array_buffer + KHeaderWAL + KHeaderEntry, data.data(), data.size());
      uint32_t crc = crc32c::Value(commit_to_char_array_buffer + KHeaderWAL, data.size() + KHeaderEntry);
      crc = crc32c::Mask(crc);
      EncodeFixed32(commit_to_char_array_buffer + 2 + 4, crc);
      space_needed = ((space_needed / this->_buffsize) * this->_buffsize + !!(space_needed % this->_buffsize) * this->_buffsize);
      if(NoFDBConfig::calculate_write_amplification){
        this->_wal_write_bytes[thread_id] = this->_wal_write_bytes[thread_id] + space_needed;
      }
      status = DirectAppend(Slice(commit_to_char_array_buffer, space_needed), true);
      spdk_dma_free(commit_to_char_array_buffer);
    }
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t elapsed = _clock->NowMicros() - before;
  submit_buffered_append_perf_counter_.AddTiming(elapsed);
  NoFDBDiagnosticsRecordStage("wal_submit_buffered_us", elapsed);
#endif
  return status;
}

Status NoFDBWAL::Append(const Slice& data, uint64_t thread_id, uint64_t sequence_nr, bool sync) 
{
  assert(thread_id < _thread_num);
  Status status = Status::OK();
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  size_t space_needed;
  char* commit_to_char_array_buffer;
  if(NoFDBConfig::calculate_write_amplification){
    this->_client_write_bytes[thread_id] = this->_client_write_bytes[thread_id] + data.size();
  }
  
  if (sync || !_buffered) {
    space_needed = KHeaderWAL + KHeaderEntry + data.size();
    commit_to_char_array_buffer = (char*)spdk_dma_zmalloc(space_needed, this->_buffsize, nullptr);
    EncodeFixed16(commit_to_char_array_buffer, 0xff);
    EncodeFixed32(commit_to_char_array_buffer + 2, this->_version);
    EncodeFixed64(commit_to_char_array_buffer + 2 + 4 + 4, data.size() + KHeaderEntry);
    EncodeFixed64(commit_to_char_array_buffer + KHeaderWAL, data.size());
    EncodeFixed64(commit_to_char_array_buffer + KHeaderWAL + 8, sequence_nr);
    memcpy(commit_to_char_array_buffer + KHeaderWAL + KHeaderEntry, data.data(), data.size());
    uint32_t crc = crc32c::Value(commit_to_char_array_buffer + KHeaderWAL, data.size() + KHeaderEntry);
    crc = crc32c::Mask(crc);
    EncodeFixed32(commit_to_char_array_buffer + 2 + 4, crc);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t prepare_elapsed = _clock->NowMicros() - before;
    prepare_append_perf_counter_.AddTiming(prepare_elapsed);
    NoFDBDiagnosticsRecordStage("wal_prepare_append_us", prepare_elapsed);
#endif
    space_needed = ((space_needed / this->_buffsize) * this->_buffsize + !!(space_needed % this->_buffsize) * this->_buffsize);
    if(NoFDBConfig::calculate_write_amplification){
      this->_wal_write_bytes[thread_id] = this->_wal_write_bytes[thread_id] + space_needed;
    }
    status = DirectAppend(Slice(commit_to_char_array_buffer, space_needed), true);
    spdk_dma_free(commit_to_char_array_buffer);
  } else if (_buffered) {
#ifdef NOFDB_ENABLE_DIAGNOSTICS
    uint64_t prepare_elapsed = _clock->NowMicros() - before;
    prepare_append_perf_counter_.AddTiming(prepare_elapsed);
    NoFDBDiagnosticsRecordStage("wal_prepare_append_us", prepare_elapsed);
#endif
    status = BufferedAppend(data, thread_id, sequence_nr);
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t total_elapsed = _clock->NowMicros() - before;
  total_append_perf_counter_.AddTiming(total_elapsed);
  NoFDBDiagnosticsRecordStage("wal_append_total_us", total_elapsed);
#endif
  return status;
}

Status NoFDBWAL::ReplayUnordered(NoFDBMemtable* mem, SequenceNumber* seq) 
{
  NOFDB_LOG_INFO("INFO: WAL: Replaying unordered WAL\n");
  Status status = Status::OK();
  if (_log.Empty()) {
    NOFDB_LOG_INFO("INFO: WAL: <EMPTY> unoredered replayed\n");
    return status;
  }
  WriteOptions wo;
  Slice record;

  NofCommitReaderString reader;
  struct ReplayEntry {
    uint64_t sequence = 0;
    bool compact_put = false;
    std::string key;
    std::string value;
    std::string batch;
  };
  std::vector<ReplayEntry> entries;

  std::string commit_string;
  status = FromStatus(_log.ReadAll(commit_string));
  if (!status.ok()) {
    return status;
  }

  _committer.GetCommitReaderString(&commit_string, &reader);
  uint64_t entries_found = 0;
  while (_committer.WALSeekCommitReaderString(reader, &record, this->_version, this->_buffsize)) {
    if (nofdb_wal_record::LooksLikeCompactPut(record)) {
      nofdb_wal_record::CompactPutView view;
      status = nofdb_wal_record::DecodeCompactPut(record, &view);
      if (!status.ok()) {
        break;
      }
      ReplayEntry entry;
      entry.sequence = view.sequence;
      entry.compact_put = true;
      entry.key.assign(view.key.data(), view.key.size());
      entry.value.assign(view.value.data(), view.value.size());
      entries.push_back(std::move(entry));
      entries_found++;
      continue;
    }
    if (nofdb_wal_record::LooksLikeCompactPutBatch(record)) {
      uint32_t record_count = 0;
      status = nofdb_wal_record::DecodeCompactPutBatchCount(record,
                                                            &record_count);
      if (!status.ok()) {
        break;
      }
      uint64_t batch_offset = nofdb_wal_record::kCompactPutBatchHeaderSize;
      for (uint32_t i = 0; i < record_count; ++i) {
        nofdb_wal_record::CompactPutView view;
        status = nofdb_wal_record::DecodeCompactPutBatchNext(
            record, &batch_offset, &view);
        if (!status.ok()) {
          break;
        }
        ReplayEntry entry;
        entry.sequence = view.sequence;
        entry.compact_put = true;
        entry.key.assign(view.key.data(), view.key.size());
        entry.value.assign(view.value.data(), view.value.size());
        entries.push_back(std::move(entry));
        entries_found++;
      }
      if (!status.ok()) {
        break;
      }
      if (batch_offset != record.size()) {
        status = Status::Corruption("compact WAL put batch trailing bytes");
        break;
      }
      continue;
    }

    size_t data_point = 0;
    while (data_point < record.size()) {
      if (record.size() - data_point < 2 * sizeof(uint64_t)) {
        status = Status::Corruption();
        break;
      }
      uint64_t data_size = DecodeFixed64(record.data() + data_point);
      uint64_t seq_nr =
          DecodeFixed64(record.data() + data_point + sizeof(uint64_t));
      if (data_size > record.size() - 2 * sizeof(uint64_t) - data_point) {
        status = Status::Corruption();
        break;
      }
      ReplayEntry entry;
      entry.sequence = seq_nr;
      entry.batch.assign(record.data() + data_point + 2 * sizeof(uint64_t),
                         data_size);
      entries.push_back(std::move(entry));
      entries_found++;
      data_point += data_size + 2 * sizeof(uint64_t);
    }
    if (!status.ok()) {
      break;
    }
  }
  _committer.CloseCommitString(reader);
  if (!status.ok()) {
    return status;
  }

  std::sort(entries.begin(), entries.end(),
      [](const ReplayEntry& a, const ReplayEntry& b) {
        return a.sequence < b.sequence;
      });

  for (const auto& entry : entries) {
    if (entry.compact_put) {
      status = mem->Put(wo, Slice(entry.key.data(), entry.key.size()),
                        Slice(entry.value.data(), entry.value.size()),
                        entry.sequence);
      if (!status.ok()) {
        break;
      }
      if (entry.sequence > *seq) {
        *seq = entry.sequence;
      }
      continue;
    }
    WriteBatch batch;
    status = WriteBatchInternal::SetContents(
        &batch, Slice(entry.batch.data(), entry.batch.size()));
    if (!status.ok()) {
      break;
    }
    status = mem->Write(wo, &batch);
    if (!status.ok()) {
      break;
    }
    const SequenceNumber last_seq = WriteBatchInternal::Sequence(&batch) +
                                    WriteBatchInternal::Count(&batch) - 1;
    if (last_seq > *seq) {
      *seq = last_seq;
    }
  }
  NOFDB_LOG_INFO("INFO: WAL: <NOT-EMPTY> Replayed unordered WAL\n");
  return status;
}

uint64_t NoFDBWAL::GetBufferAddr(uint64_t thread_id, uint64_t buffer_id, uint64_t offset, void** buffer_addr) {
  void* buffers = nullptr;
  uint64_t offset_base = 0;
  this->_buffers->WALGetBuffer(&buffers, _wal_id, _buffsize * _thread_num * NoFDBConfig::wal_buffers_log_num, offset_base);
  buffers = (void*)((char*)buffers + thread_id * _buffsize * NoFDBConfig::wal_buffers_log_num + _buffsize * buffer_id + offset);
  *buffer_addr = buffers;
  return (offset_base + (thread_id * _buffsize * NoFDBConfig::wal_buffers_log_num + _buffsize * buffer_id + offset));
}

Status NoFDBWAL::SetSync(uint64_t thread_id, uint64_t buffer_id) {
  Status status = Status::OK();
  void* buffer_addr = nullptr;
  this->GetBufferAddr(thread_id, buffer_id, 0, &buffer_addr);
  EncodeFixed16((char*)buffer_addr, 0x11);
  return status;
}

Status NoFDBWAL::SetAsync(uint64_t thread_id, uint64_t buffer_id) {
  Status status = Status::OK();
  void* buffer_addr = nullptr;
  this->GetBufferAddr(thread_id, buffer_id, 0, &buffer_addr);
  EncodeFixed16((char*)buffer_addr, 0xff);
  return status;
}

Status NoFDBWAL::SetInit(uint64_t thread_id, uint64_t buffer_id) {
  Status status = Status::OK();
  void* buffer_addr = nullptr;
  this->GetBufferAddr(thread_id, buffer_id, 0, &buffer_addr);
  EncodeFixed16((char*)buffer_addr, 0x0);
  return status;
}

Status NoFDBWAL::SetNow(uint64_t thread_id, uint64_t buffer_id) {
  Status status = Status::OK();
  void* buffer_addr = nullptr;
  this->GetBufferAddr(thread_id, buffer_id, 0, &buffer_addr);
  EncodeFixed16((char*)buffer_addr, 0xcc);
  return status;
}

bool NoFDBWAL::FindeBuffer(uint64_t thread_id) {
  void* buffer_addr = nullptr;
  for(uint64_t i = 0; i < NoFDBConfig::wal_buffers_log_num; i++){
    if(_buffer_completions[thread_id][i]->status == 0 || _buffer_completions[thread_id][i]->status == 2){
      _buffer_completions[thread_id][i]->status = 0;
      _buffer_completions[thread_id][i]->error_code = 0;
      _buff_choose[thread_id] = i;
      _buff_pos[thread_id] = KHeaderWAL;
      this->SetNow(thread_id, i);
      uint64_t offset_base = this->GetBufferAddr(thread_id, i, 0, &buffer_addr);
      EncodeFixed32((char*)buffer_addr + 2, this->_version);
      EncodeFixed32((char*)buffer_addr + 2 + 4, 0);
      EncodeFixed64((char*)buffer_addr + 2 + 4 + 4, 0);
      this->_rdma_block->SendBuffer(buffer_addr, 18, offset_base, thread_id);
      return true;
    }
  }
  return false;
}

Status NoFDBWAL::Reset() {
  NOFDB_LOG_DEBUG("DEBUG: WAL: Resetting WAL\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  this->MarkInactive();
  Status status = FromStatus(_log.ResetAll());
  memset(this->_end_flag, 0, this->_buffsize);
  NOFLOG::LogOperationCompletion completion;
  completion.finished = false;
  completion.error_code = 0;
  completion.buffer = nullptr;
  this->_nof_client
      ->submit_background_replicated_write<NOFLOG::complete_function,
                                           NOFLOG::LogOperationCompletion*>(
          (this->_min_lba) * this->_lba_size, this->_buffsize,
          this->_end_flag, NOFLOG::LogCompleteFunction, &completion,
          NoFIOEngineSource::WAL);
  while (!completion.finished.load(std::memory_order_acquire)) {
  }
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  reset_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  return status;
}

Status NoFDBWAL::Recover(bool is_degraded_service) 
{
  Status status = Status::OK();
  NOFDB_LOG_DEBUG("DEBUG: WAL: Recovering WAL log pointers\n");
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  uint64_t before = _clock->NowMicros();
#endif
  Slice record;
  NofCommitReaderString reader;
  
  std::string commit_string;
  status = FromStatus(_log.ReadAllForce(commit_string));
  if (!status.ok()) {
    return status;
  }
  bool* is_recovery = new bool;
  *is_recovery = true;
  _committer.GetCommitReaderString(&commit_string, &reader);
  while (_committer.WALSeekCommitReaderString(reader, &record, this->_version, this->_buffsize, is_recovery));
  printf("recover: before head %lu\n", _log.GetWriteHead());
  status = FromStatus(_log.RecoverPointers(reader.commit_ptr / _lba_size  + _log.GetLbaMin()));
  printf("recover: after_head %lu\n", _log.GetWriteHead());
  _committer.CloseCommitString(reader);
#ifdef NOFDB_ENABLE_DIAGNOSTICS
  recovery_perf_counter_.AddTiming(_clock->NowMicros() - before);
#endif
  delete is_recovery;
  if(is_degraded_service){
    for(uint64_t i = 0; i < this->_thread_num; i++){
      for(uint64_t j = 0; j < NoFDBConfig::wal_buffers_log_num; j++){
        void* buffer;
        this->GetBufferAddr(i, j, 0, &buffer);
        uint16_t async_flag = DecodeFixed16((char*)buffer);
        if(async_flag == 0xcc || async_flag == 0xff){
          this->_buff_choose[i] = j;
          uint64_t offset = DecodeFixed64((char*)buffer + 2 + 4 + 4) + KHeaderWAL;
          this->_buff_pos[i] = offset;
          break;
        }
      }
    }
  }
  return status;
}

Status NoFDBWAL::Replay(NoFDBMemtable* mem, SequenceNumber* seq) 
{
  Status status = Status::OK();
  if (_log.Empty()) {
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
  Status status = DataSync(thread_id);
  return status;
}

void WalCompletionFunction(void* ctx, NoFOpAck ack){
  WalOperationCompletion* completion = (WalOperationCompletion*)ctx;
  completion->status = 2;
  EncodeFixed16((char*)completion->buffer_addr, 0x11);
  //completion->rdma_block->SendBuffer(completion->buffer_addr, 2, completion->offset_base);
}

}  // namespace ROCKSDB_NAMESPACE
