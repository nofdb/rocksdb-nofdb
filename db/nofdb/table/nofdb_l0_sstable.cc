#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_l0_sstable.h"
#include "db/nofdb/table/iterators/sstable_iterator.h"
#include "db/nofdb/table/iterators/sstable_iterator_compressed.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/table/nofdb_sstable_reader.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "nofdb_l0_sstable.h"

namespace ROCKSDB_NAMESPACE {

NoFDBL0SSTable::NoFDBL0SSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info, 
                                NoFDBSSTableAllocator* sstable_allocator)
    : NoFDBSSTable(whoami, info, sstable_allocator),
    cv_(&mutex_),
    clock_(SystemClock::Default().get())
{
  // unset
  for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_L0_readers; i++) {
    read_queue_[i] = 0;
  }
}

NoFDBL0SSTable::~NoFDBL0SSTable() = default;

// TRACE: Flush Mem -> L0
NoFDBSSTableBuilder* NoFDBL0SSTable::NewBuilder(SSMetaData* meta) 
{
  meta->level = 0;
  return new NoFDBSSTableBuilder(this, meta,
                                 NoFDBConfig::use_sstable_encoding);
}

Status NoFDBL0SSTable::WriteSSTable(const Slice& content, SSMetaData* meta, const InternalKeyComparator* icmp, SSTableIndexCompressed** iterator){
  NOFDB_LOG_INFO("L0 WriteSSTable start: level %lu file %lu\n", meta->level, this->sstable_allocator_->SpaceAvailable(meta->level));
  // The callee has to check beforehand if there is enough space.
  if (!this->sstable_allocator_->SpaceAvailable(0))
  {
    NOFDB_LOG_ERROR("ERROR: Writing L0 SSTable: insufficient LBA space\n");
    return Status::NoSpace();
  }
  // 1. 得到新分配块地址，更新元数据
  Status status = Status::OK();
  std::pair<uint64_t, uint64_t> new_lba_range;
  uint64_t lba_offset;
  status = this->sstable_allocator_->AllocateSSTableAddr(0, new_lba_range);
  #ifdef PRINT_CONTENT
  std::cout << "--> L0 WriteSSTable() function: " << std::endl;
  std::cout << "    free sstable count of this level after allocated: " << this->sstable_allocator_->GetSpaceAvailableInFiles(0) << std::endl;
  #endif
  if (!status.ok())
    return status;
  // 2. 调用写接口，指定写入的内容、大小等
  status = DoWrite(new_lba_range, lba_offset, content.data(),
                   content.size(), true, false, nullptr, false,
                   NoFIOEngineSource::Flush);
  if (!status.ok())
    return status;
  // 3. Set metadata
  SSMetaData::SetLBAInfo(meta, new_lba_range.first, new_lba_range.second);
  SSMetaData::SetLBAOffset(meta, lba_offset);

  if(NoFDBConfig::insert_cache_while_create_new_sstable){
    if(icmp == nullptr || iterator == nullptr){
      NOFDB_LOG_ERROR("WriteSSTable: icmp == nullptr || iterator == nullptr\n");
      return status;
    }
    char* data = (char*)content.data();
    if (NoFDBConfig::use_sstable_encoding){
      if (content.size() < 2 * sizeof(uint64_t)) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt table header size %lu\n", content.size());
        return Status::Corruption("bad encoded SSTable header");
      }
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if (size == 0 || size > content.size() || count == 0) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt table SIZE %lu COUNT %lu \n", size, count);
        return Status::Corruption("bad encoded SSTable index");
      }
      NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
      *iterator = new SSTableIndexCompressed(icmp->user_comparator(), data, size, count, meta->LBAInfo.lba_start_ * this->lba_size_, this->lba_size_, false);
      if (!(*iterator)->ok()) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt index while creating cache iterator\n");
        return (*iterator)->status();
      }
    }else{
      NOFDB_LOG_ERROR("WriteSSTable: index_cache only support encoding\n");
      return status;
    }
  }

  #ifdef TEST_GET
  std::cout << "--> L0 WriteSSTable() function: " << std::endl;
  std::cout << "    to-write data: " << std::endl;
  for (size_t i = 0; i < content.size(); i++)
    std::cout << content.data()[i];
  std::cout << std::endl;
  std::cout << "    to-write data size: " << content.size() << std::endl;
  #endif
  
  return status;
}

Status NoFDBL0SSTable::WriteSSTable(const Slice& content, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp,  SSTableIndexCompressed** iterator){
  NOFDB_LOG_INFO("L0 WriteSSTable start: level %lu file %lu\n", meta->level, this->sstable_allocator_->SpaceAvailable(meta->level));
  // The callee has to check beforehand if there is enough space.
  if (!this->sstable_allocator_->SpaceAvailable(0))
  {
    NOFDB_LOG_ERROR("ERROR: Writing L0 SSTable: insufficient LBA space\n");
    return Status::NoSpace();
  }
  // 1. 得到新分配块地址，更新元数据
  Status status = Status::OK();
  std::pair<uint64_t, uint64_t> new_lba_range;
  uint64_t lba_offset;
  status = this->sstable_allocator_->AllocateSSTableAddr(0, new_lba_range);
  #ifdef PRINT_CONTENT
  std::cout << "--> L0 WriteSSTable() function: " << std::endl;
  std::cout << "    free sstable count of this level after allocated: " << this->sstable_allocator_->GetSpaceAvailableInFiles(0) << std::endl;
  #endif
  if (!status.ok())
    return status;
  // 2. 调用写接口，指定写入的内容、大小等
  status = DoWrite(new_lba_range, lba_offset, content.data(),
                   content.size(), true, true, batch_ios, is_submit,
                   NoFIOEngineSource::Flush);
  if (!status.ok())
    return status;
  // 3. Set metadata
  SSMetaData::SetLBAInfo(meta, new_lba_range.first, new_lba_range.second);
  SSMetaData::SetLBAOffset(meta, lba_offset);

  if(NoFDBConfig::insert_cache_while_create_new_sstable){
    if(icmp == nullptr || iterator == nullptr){
      NOFDB_LOG_ERROR("WriteSSTable: icmp == nullptr || iterator == nullptr\n");
      return status;
    }
    char* data = (char*)content.data();
    if (NoFDBConfig::use_sstable_encoding){
      if (content.size() < 2 * sizeof(uint64_t)) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt table header size %lu\n", content.size());
        return Status::Corruption("bad encoded SSTable header");
      }
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if (size == 0 || size > content.size() || count == 0) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt table SIZE %lu COUNT %lu \n", size, count);
        return Status::Corruption("bad encoded SSTable index");
      }
      NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
      *iterator = new SSTableIndexCompressed(icmp->user_comparator(), data, size, count, meta->LBAInfo.lba_start_ * this->lba_size_, this->lba_size_, false);
      if (!(*iterator)->ok()) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt index while creating cache iterator\n");
        return (*iterator)->status();
      }
    }else{
      NOFDB_LOG_ERROR("WriteSSTable: index_cache only support encoding\n");
      return status;
    }
  }

  #ifdef TEST_GET
  std::cout << "--> L0 WriteSSTable() function: " << std::endl;
  std::cout << "    to-write data: " << std::endl;
  for (size_t i = 0; i < content.size(); i++)
    std::cout << content.data()[i];
  std::cout << std::endl;
  std::cout << "    to-write data size: " << content.size() << std::endl;
  #endif
  
  return status;
}

void NoFDBL0SSTable::DeferFlushWrite(void* deferred_flush) 
{
  DeferredFlush* deferred = reinterpret_cast<DeferredFlush*>(deferred_flush);
  while (true) 
  {
    // Wait for task
    deferred->mutex_.Lock();
    if (deferred->index_ >= deferred->deferred_builds_.size()) {
      // Host asked the defer thread to die, so die.
      if (deferred->last_) {
        break;
      }
      deferred->new_task_.Wait();
    }

    // Set current task
    NoFDBSSTableBuilder* current_builder =
        deferred->deferred_builds_[deferred->index_];
    deferred->mutex_.Unlock();

    // Process task
    Status s = Status::OK();
    if (current_builder == nullptr) 
    {
      NOFDB_LOG_ERROR("ERROR: Deferred flush: current builder == nullptr");
      s = Status::Corruption();
    }
    else 
    {
      s = current_builder->Flush();
    }
    // TODO: error must be stored in deferred data to propogate the issue.

    // Add to metas
    deferred->mutex_.Lock();
    if (!s.ok()) {
      NOFDB_LOG_ERROR("ERROR: Deferred flush: error writing table\n");
    } else {
      deferred->metas_->push_back(*current_builder->GetMeta());
      delete current_builder;
      deferred->deferred_builds_[deferred->index_] = nullptr;
    }

    // Finish task
    deferred->index_++;
    deferred->new_task_.SignalAll();
    deferred->mutex_.Unlock();
  }
  // Die
  deferred->done_ = true;
  deferred->new_task_.SignalAll();
  deferred->mutex_.Unlock();
}

// TRACE: Flush L0
Status NoFDBL0SSTable::FlushSSTable(NoFDBSSTableBuilder** builder,
                                    std::vector<SSMetaData*>& new_metas,
                                    std::vector<SSMetaData>& metas, const InternalKeyComparator* icmp, std::vector<SSTableIndexCompressed*>* iterators){
  Status status = Status::OK();
  // Setup flush task
  NoFDBSSTableBuilder* current_builder = *builder;
  if(NoFDBConfig::calculate_write_amplification){
    this->_flush_write_bytes.fetch_add(current_builder->GetBufferSize(), std::memory_order_seq_cst);
  }
  // Either defer or block current thread and do it now
  if (NoFDBConfig::flushes_allow_deferring_writes){
    // It is possible the deferred threads mailbox is full, be polite and wait.
    deferred_.mutex_.Lock();
    while (deferred_.deferred_builds_.size() > deferred_.index_ &&
           deferred_.deferred_builds_.size() - deferred_.index_ >
               NoFDBConfig::flushing_maximum_deferred_writes) 
    {
      deferred_.new_task_.Wait();
    }

    // Push task to deferred thread
    deferred_.deferred_builds_.push_back(current_builder);
    deferred_.new_task_.SignalAll();
    deferred_.mutex_.Unlock();

    return status;
  }else{
    // Flush manually
    // TRACE: Flush L0
    if(NoFDBConfig::insert_cache_while_create_new_sstable){
      SSTableIndexCompressed** iterator = new SSTableIndexCompressed*[1];
      status = current_builder->Flush(false, nullptr, false, icmp, iterator);
      iterators->push_back(*iterator);
    }else{
      status = current_builder->Flush();
    }
    if (!status.ok()) {
      NOFDB_LOG_ERROR("ERROR: Compaction: Error writing table\n");
    }

    metas.push_back(*new_metas[new_metas.size() - 1]);
    // Cleanup our work and create a new task.
    delete current_builder;
    return status;
  }
}

// TRACE: Flush Mem -> L0
Status NoFDBL0SSTable::FlushMemTable(NoFDBMemtable* mem,
                                     std::vector<SSMetaData>& metas,
                                     uint8_t parallel_number, Env* env){
  NOFDB_LOG_INFO("FlushMemTable start: meta.size %lu\n", metas.size());
  Status status = Status::OK();
  std::vector<SSMetaData*> new_metas;
  new_metas.push_back(new SSMetaData);
  NoFDBSSTableBuilder* builder;

  uint64_t before = NOFDB_DIAG_TIME_START(clock_);
  // Spawn worker threads if needed
  if (NoFDBConfig::flushes_allow_deferring_writes) 
  {
    deferred_.metas_ = &metas;
    deferred_.index_ = 0;
    deferred_.last_ = false;
    deferred_.done_ = false;
    deferred_.deferred_builds_.clear();
    env->Schedule(&NoFDBL0SSTable::DeferFlushWrite, &(this->deferred_),
                  rocksdb::Env::LOW);
  }
  // TRACE: Flush Mem -> L0
  builder = NewBuilder(new_metas[new_metas.size() - 1]);

  // Setup iterator
  InternalIterator* iter = mem->NewIterator();
  iter->SeekToFirst();
  if (!iter->Valid()) {
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: No valid iterator\n");
    return Status::Corruption("No valid iterator in the memtable");
  }
  NOFDB_DIAG_ADD_TIMING_SINCE(flush_prepare_perf_counter_, clock_, before);

  before = NOFDB_DIAG_TIME_START(clock_);
  // Iterate over SSTable iterator, merge and write
  for (; iter->Valid(); iter->Next()) 
  {
    const Slice& key = iter->key();
    const Slice& value = iter->value();
    // Swap if necessary, we do not want enormous L0 -> L1 compactions.
    if ((builder->GetSize() + builder->EstimateSizeImpact(key, value) +
         this->lba_size_ - 1) /
            this->lba_size_ >=
        (NoFDBConfig::level_sstable_max_size_in_bytes[0] + this->lba_size_ - 1) / this->lba_size_) 
    {
      NOFDB_LOG_INFO("FlushMemTable: add new meta\n");
      builder->Finalise();
      NOFDB_DIAG_ADD_TIMING_SINCE(flush_merge_perf_counter_, clock_, before);
      before = NOFDB_DIAG_TIME_START(clock_);
      // TRACE: Flush L0
      status = FlushSSTable(&builder, new_metas, metas);
      // Create a new task to do in the main thread
      new_metas.push_back(new SSMetaData);
      builder = NewBuilder(new_metas[new_metas.size() - 1]);
      NOFDB_DIAG_ADD_TIMING_SINCE(flush_write_perf_counter_, clock_, before);
      if (!status.ok()) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Error flushing table\n");
        break;
      }
      before = NOFDB_DIAG_TIME_START(clock_);
    }
    status = builder->Apply(key, value);
  }

  // Now write the last remaining SSTable to storage
  if (status.ok() && builder->GetSize() > 0) 
  {
    status = builder->Finalise();
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_merge_perf_counter_, clock_, before);
    before = NOFDB_DIAG_TIME_START(clock_);
    // TRACE: Flush
    status = FlushSSTable(&builder, new_metas, metas);
    // Create a new task to do in the main thread
    new_metas.push_back(new SSMetaData);
    builder = NewBuilder(new_metas[new_metas.size() - 1]);
    if (!status.ok()) {
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: Error flushing table\n");
    }
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_write_perf_counter_, clock_, before);
  }

  before = NOFDB_DIAG_TIME_START(clock_);
  // Teardown
  if (NoFDBConfig::flushes_allow_deferring_writes) 
  {
    deferred_.mutex_.Lock();
    deferred_.last_ = true;
    deferred_.new_task_.SignalAll();
    while (!deferred_.done_) {
      deferred_.new_task_.Wait();
      deferred_.mutex_.Unlock();
    }
    NOFDB_LOG_DEBUG("Deferred flush quiting \n");
  }
  // Force parallel number of all created metas
  for (auto nmeta : metas) {
    nmeta.L0.parallel_no = parallel_number;
  }
  // Delete stuff
  for (auto nmeta : new_metas) {
    delete nmeta;
  }
  NOFDB_DIAG_ADD_TIMING_SINCE(flush_finish_perf_counter_, clock_, before);
  NOFDB_LOG_INFO("FlushMemTable end: meta.size %lu\n", metas.size());

  return status;
}

Status NoFDBL0SSTable::FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number,
                                      Env* env, const InternalKeyComparator* icmp, std::vector<SSTableIndexCompressed*>& iterators){
  NOFDB_LOG_INFO("FlushMemTable start: meta.size %lu\n", metas.size());
  Status status = Status::OK();
  std::vector<SSMetaData*> new_metas;
  new_metas.push_back(new SSMetaData);
  NoFDBSSTableBuilder* builder;

  uint64_t before = NOFDB_DIAG_TIME_START(clock_);

  builder = NewBuilder(new_metas[new_metas.size() - 1]);

  InternalIterator* iter = mem->NewIterator();
  iter->SeekToFirst();
  if (!iter->Valid()){
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: No valid iterator\n");
    return Status::Corruption("No valid iterator in the memtable");
  }
  NOFDB_DIAG_ADD_TIMING_SINCE(flush_prepare_perf_counter_, clock_, before);

  before = NOFDB_DIAG_TIME_START(clock_);
  for (; iter->Valid(); iter->Next()){
    const Slice& key = iter->key();
    const Slice& value = iter->value();
    if ((builder->GetSize() + builder->EstimateSizeImpact(key, value) + this->lba_size_ - 1) / this->lba_size_ >=
        (NoFDBConfig::level_sstable_max_size_in_bytes[0] + this->lba_size_ - 1) / this->lba_size_){
      NOFDB_LOG_INFO("FlushMemTable: add new meta\n");
      builder->Finalise();
      NOFDB_DIAG_ADD_TIMING_SINCE(flush_merge_perf_counter_, clock_, before);
      before = NOFDB_DIAG_TIME_START(clock_);
      status = FlushSSTable(&builder, new_metas, metas, icmp, &iterators);
      new_metas.push_back(new SSMetaData);
      builder = NewBuilder(new_metas[new_metas.size() - 1]);
      NOFDB_DIAG_ADD_TIMING_SINCE(flush_write_perf_counter_, clock_, before);
      if (!status.ok()) {
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Error flushing table\n");
        break;
      }
      before = NOFDB_DIAG_TIME_START(clock_);
    }
    status = builder->Apply(key, value);
  }
  if (status.ok() && builder->GetSize() > 0){
    status = builder->Finalise();
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_merge_perf_counter_, clock_, before);
    before = NOFDB_DIAG_TIME_START(clock_);
    status = FlushSSTable(&builder, new_metas, metas, icmp, &iterators);
    new_metas.push_back(new SSMetaData);
    builder = NewBuilder(new_metas[new_metas.size() - 1]);
    if (!status.ok()){
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: Error flushing table\n");
    }
    NOFDB_DIAG_ADD_TIMING_SINCE(flush_write_perf_counter_, clock_, before);
  }

  before = NOFDB_DIAG_TIME_START(clock_);

  for (auto nmeta : metas){
    nmeta.L0.parallel_no = parallel_number;
  }
  // Delete stuff
  for (auto nmeta : new_metas){
    delete nmeta;
  }
  NOFDB_DIAG_ADD_TIMING_SINCE(flush_finish_perf_counter_, clock_, before);
  NOFDB_LOG_INFO("FlushMemTable end: meta.size %lu\n", metas.size());

  return status;
}

// TODO: this is better than locking around the entire read, but we have to
// investigate the performance.
uint8_t NoFDBL0SSTable::request_read_queue() 
{
  uint8_t picked_reader = NoFDBConfig::number_of_concurrent_L0_readers;
  mutex_.Lock();
  for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_L0_readers; i++) 
  {
    if (read_queue_[i] == 0) {
      picked_reader = i;
      break;
    }
  }
  while (picked_reader >= NoFDBConfig::number_of_concurrent_L0_readers) 
  {
    cv_.Wait();
    for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_L0_readers;
         i++) {
      if (read_queue_[i] == 0) {
        picked_reader = i;
        break;
      }
    }
  }
  read_queue_[picked_reader] += 1;
  mutex_.Unlock();
  return picked_reader;
}

void NoFDBL0SSTable::release_read_queue(uint8_t reader) 
{
  mutex_.Lock();
  assert(reader < NoFDBConfig::number_of_concurrent_L0_readers &&
         read_queue_[reader] != 0);
  read_queue_[reader] = 0;
  cv_.SignalAll();
  mutex_.Unlock();
}

Status NoFDBL0SSTable::ReadSSTable(Slice* sstable, const SSMetaData& meta) 
{
  NOFDB_LOG_INFO("ReadSSTable start\n");
  Status s = Status::OK();
  // invalid metadata
  auto lba_space_range = this->sstable_allocator_->GetLbaUsedSpace();
  if (meta.LBAInfo.lba_start_ < lba_space_range.first || meta.LBAInfo.lba_start_ > lba_space_range.second || 
      meta.LBAInfo.lba_end_ > lba_space_range.second ||
      meta.LBAInfo.lba_offset_ > (lba_space_range.second - lba_space_range.first)) 
  {
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: Invalid metadata\n");
    NOFDB_LOG_INFO("ReadSSTable end\n");
    return Status::Corruption("Invalid metadata");
  }
  
  sstable->clear();
  uint8_t readernr = request_read_queue();
  char* data = new char[meta.LBAInfo.lba_offset_ * this->lba_size_];
  
  NOFDB_LOG_INFO("ReadSSTable DoRead start\n");

  // 1. 调用读取接口，传入起始地址、读入缓冲区等
  s = DoRead(std::pair<uint64_t, uint64_t>(meta.LBAInfo.lba_start_, meta.LBAInfo.lba_end_),
             meta.LBAInfo.lba_offset_,
             data, false, NoFIOEngineSource::User);
  NOFDB_LOG_INFO("ReadSSTable DoRead end\n");
  // 这里需要阻塞，直到读到 sstable
  release_read_queue(readernr);
  // 2. 通过读入缓冲区 data 创建 Slice
  // how to check data has content?
  if (!s.ok())
  {
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: failed reading L0 table %lu at location %lu %lu\n",
                      meta.version_no, meta.LBAInfo.lba_start_, meta.LBAInfo.lba_offset_);
    delete[] data;
    // exit(-1);
    NOFDB_LOG_INFO("ReadSSTable end\n");
    return Status::Corruption();
  }

  *sstable = Slice(data, meta.LBAInfo.lba_offset_ * this->lba_size_);

  #ifdef TEST_GET
  std::cout << "--> L0 ReadSSTable() function: " << std::endl;
  std::cout << "    to-read  data: " << std::endl;
  for (size_t i = 0; i < (*sstable).size(); i++)
    std::cout << (*sstable).data()[i];
  std::cout << std::endl;
  std::cout << "    to-read  data size: " << (*sstable).size() << std::endl;
  #endif

  NOFDB_LOG_INFO("ReadSSTable end\n");
  return s;
}

Status NoFDBL0SSTable::BatchRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, char* data, bool is_complete){
    Status status = Status::OK();
    NoFIORequest batch_io;
    batch_io.buffer = data;
    batch_io.offset = lba_max_range.first * this->lba_size_;
    batch_io.len = lba_offset * this->lba_size_;
    batch_io.source = NoFIOEngineSource::User;
    std::vector<NoFIORequest> batch_submit;
    batch_submit.push_back(batch_io);
    this->nof_client_->submit_local_read_batch(batch_submit);
    if(is_complete){
      this->nof_client_->wait_local_batch();
    }
    return status;
}

Status NoFDBL0SSTable::GetReadSSTables(Slice* sstable, const std::vector<SSMetaData*>& sstable_metas){
  NOFDB_LOG_INFO("GetReadSSTables start\n");
  Status status = Status::OK();
  uint64_t counts = sstable_metas.size();
  uint64_t submit_count = 0;
  for(uint64_t i = 0; i < counts; i++){
    submit_count++;
    SSMetaData meta = *sstable_metas[i];
    auto lba_space_range = this->sstable_allocator_->GetLbaUsedSpace();
    if (meta.LBAInfo.lba_start_ < lba_space_range.first || meta.LBAInfo.lba_start_ > lba_space_range.second || 
        meta.LBAInfo.lba_end_ > lba_space_range.second ||
        meta.LBAInfo.lba_offset_ > (lba_space_range.second - lba_space_range.first)){
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: Invalid metadata\n");
      return Status::Corruption("Invalid metadata");
    }
    
    sstable[i].clear();
    char* data = (char*)spdk_dma_zmalloc(meta.LBAInfo.lba_offset_ * this->lba_size_, this->lba_size_, nullptr);
    
    NOFDB_LOG_INFO("GetReadSSTables DoRead start\n");
    if(submit_count % NoFDBConfig::batch_processing_multiplier == 0 || i == counts - 1){
      status = BatchRead(std::pair<uint64_t, uint64_t>(meta.LBAInfo.lba_start_, meta.LBAInfo.lba_end_), meta.LBAInfo.lba_offset_, data, true);
    }else{
      status = BatchRead(std::pair<uint64_t, uint64_t>(meta.LBAInfo.lba_start_, meta.LBAInfo.lba_end_), meta.LBAInfo.lba_offset_, data, false);
    }
    NOFDB_LOG_INFO("GetReadSSTables DoRead end\n");
    if (!status.ok()){
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: failed reading L0 table %lu at location %lu %lu\n", meta.version_no, meta.LBAInfo.lba_start_, meta.LBAInfo.lba_offset_);
      spdk_dma_free(data);
      return Status::Corruption();
    }
    sstable[i] = Slice(data, meta.LBAInfo.lba_offset_ * this->lba_size_);
  }
  NOFDB_LOG_INFO("GetReadSSTables end\n");
  return status;
}

Iterator* NoFDBL0SSTable::NewIterator(const SSMetaData& meta,
                                      const Comparator* cmp) 
{
  NOFDB_LOG_INFO("NewIterator start\n");
  Status s;
  Slice sstable;
  NOFDB_LOG_INFO("NewIterator ReadSSTable start\n");
  s = ReadSSTable(&sstable, meta);
  NOFDB_LOG_INFO("NewIterator ReadSSTable end\n");
  if (!s.ok()) 
  {
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: Failed reading L0\n");
    return nullptr;
  }
  char* data = (char*)sstable.data();
  if (NoFDBConfig::use_sstable_encoding) 
  {
    uint64_t size = DecodeFixed64(data);
    // TODO: 这里 count 什么含义
    uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
    #ifdef PRINT_CONTENT
    std::cout << "in encoding size: " << size << std::endl;
    std::cout << "in encoding count: " << count << std::endl;
    #endif
    if (size == 0 || count == 0) 
    {
      NOFDB_LOG_ERROR(
          "ERROR: L0 SSTable: Reading corrupt L0 header %lu %lu \n", size,
          count);
    }
    NOFDB_LOG_INFO("NewIterator end\n");
    return new SSTableIteratorCompressed(cmp, data, size, count);
  } else 
  {
    // TODO: 这里为什么是 DecodeFixed32 而不是 DecodeFixed64
    // 修改为 DecodeFixed64
    uint64_t count = DecodeFixed64(data);
    #ifdef PRINT_CONTENT
    std::cout << "not encoding count: " << count << std::endl;
    #endif
    NOFDB_LOG_INFO("NewIterator end\n");
    return new SSTableIterator(data, sstable.size(), (size_t)count,
                               &NoFDBEncoding::ParseNextNonEncoded, cmp);
  }
  NOFDB_LOG_INFO("NewIterator end\n");
}

Iterator* NoFDBL0SSTable::NewIteratorForIndexCache(const SSMetaData& meta,
                                                   const Comparator* cmp){
  NOFDB_LOG_INFO("NewIteratorForIndexCache start\n");
  Status status;
  Slice sstable;
  NOFDB_LOG_INFO("NewIteratorForIndexCache ReadSSTable start\n");
  status = ReadSSTable(&sstable, meta);
  NOFDB_LOG_INFO("NewIteratorForIndexCache ReadSSTable end\n");
  if (!status.ok()){
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: Failed reading L0\n");
    return nullptr;
  }
  char* data = (char*)sstable.data();
  if (NoFDBConfig::use_sstable_encoding){
    uint64_t size = DecodeFixed64(data);
    uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
    if (size == 0 || count == 0){
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: Reading corrupt L0 header %lu %lu \n", size, count);
    }
    NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
    return new SSTableIndexCompressed(cmp, data, size, count, meta.LBAInfo.lba_start_ * this->lba_size_, this->lba_size_);
  }else{
    NOFDB_LOG_ERROR("NewIteratorForIndexCache only support encoding\n");
    return nullptr;
  }
  NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
}

Status NoFDBL0SSTable::GetNewIterators(const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators){
  NOFDB_LOG_INFO("GetNewIterators start\n");
  Status status = Status::OK();
  uint64_t counts = sstable_metas.size();
  Slice sstable[counts];
  NOFDB_LOG_INFO("NewIterator ReadSSTable start\n");
  status = GetReadSSTables(sstable, sstable_metas);
  NOFDB_LOG_INFO("NewIterator ReadSSTable end\n");
  if(!status.ok()){
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: Failed reading L0\n");
    return Status::IOError();
  }
  for(uint64_t i = 0; i < counts; i++){
    char* data = (char*)sstable[i].data();
    if(NoFDBConfig::use_sstable_encoding){
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if(size == 0 || count == 0){
        NOFDB_LOG_ERROR("ERROR: L0 SSTable: Reading corrupt L0 header %lu %lu \n", size, count);
      }
      NOFDB_LOG_INFO("GetIterators: %lu\n", i);
      get_iterators.push_back(new SSTableIteratorCompressed(cmp, data, size, count, true));
    }else{
      uint64_t count = DecodeFixed64(data);
      NOFDB_LOG_INFO("GetIterators: %lu\n", i);
      get_iterators.push_back(new SSTableIterator(data, sstable[i].size(), (size_t)count, &NoFDBEncoding::ParseNextNonEncoded, cmp, true));
    }
  }
  NOFDB_LOG_INFO("GetNewIterators end\n");
  return status;
}

Status NoFDBL0SSTable::Get(const InternalKeyComparator& icmp,
                           const Slice& key_ptr, std::string* value_ptr,
                           const SSMetaData& meta, EntryStatus* status) {
  Iterator* it = NewIterator(meta, icmp.user_comparator());
  if (it == nullptr) 
  {
    NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt iterator\n");
    return Status::Corruption();
  }
  it->Seek(key_ptr);
  if (it->Valid()) 
  {
    ParsedInternalKey parsed_key;
    if (!ParseInternalKey(it->key(), &parsed_key, false).ok()) 
    {
      NOFDB_LOG_ERROR("ERROR: L0 SSTable: Corrupt key found\n");
    }
    if (parsed_key.type == kTypeDeletion) 
    {
      *status = EntryStatus::deleted;
      value_ptr->clear();
    } 
    else 
    {
      *status = EntryStatus::found;
      *value_ptr = it->value().ToString();
    }
  }
  else 
  {
    *status = EntryStatus::notfound;
    value_ptr->clear();
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
