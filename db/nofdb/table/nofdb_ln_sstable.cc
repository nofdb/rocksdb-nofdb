#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_ln_sstable.h"
#include "db/nofdb/table/iterators/sstable_iterator.h"
#include "db/nofdb/table/iterators/sstable_iterator_compressed.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/table/nofdb_sstable_reader.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "nofdb_ln_sstable.h"

namespace ROCKSDB_NAMESPACE {

NoFDBLNSSTable::NoFDBLNSSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info, 
                                NoFDBSSTableAllocator *sstable_allocator)
    : NoFDBSSTable(whoami, info, sstable_allocator),
      cv_(&mutex_)
{
  // unset
  for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_LN_readers; i++) {
    read_queue_[i] = 0;
  }
}

NoFDBLNSSTable::~NoFDBLNSSTable() = default;

NoFDBSSTableBuilder* NoFDBLNSSTable::NewBuilder(SSMetaData* meta) 
{
  return new NoFDBSSTableBuilder(this, meta,
                                 NoFDBConfig::use_sstable_encoding);
}

NoFDBSSTableBuilder* NoFDBLNSSTable::NewLNBuilder(SSMetaData* meta) 
{
  return new NoFDBSSTableBuilder(this, meta,
                                 NoFDBConfig::use_sstable_encoding, 1);
}

Status NoFDBLNSSTable::WriteSSTable(const Slice& content, SSMetaData* meta, uint8_t writer, const InternalKeyComparator* icmp, SSTableIndexCompressed** iterator){
  NOFDB_LOG_INFO("LN WriteSSTable start: level %lu file %lu\n", meta->level, this->sstable_allocator_->SpaceAvailable(meta->level));
  if(NoFDBConfig::calculate_write_amplification){
    this->_compaction_write_bytes.fetch_add(content.size(), std::memory_order_seq_cst);
  }
  // The callee has to check beforehand if there is enough space.
  // level has been specified?
  if (!this->sstable_allocator_->SpaceAvailable(meta->level)) 
  {
    NOFDB_LOG_ERROR("ERROR: Writing LN SSTable: insufficient LBA space\n");
    return Status::NoSpace();
  }

  std::pair<uint64_t, uint64_t> new_lba_range;
  uint64_t lba_offset;
  this->sstable_allocator_->AllocateSSTableAddr(meta->level, new_lba_range);
  #ifdef PRINT_CONTENT
  std::cout << "--> LN WriteSSTable() function: " << std::endl;
  std::cout << "    free sstable count of this level after allocated: " << this->sstable_allocator_->GetSpaceAvailableInFiles(meta->level) << std::endl;
  #endif
  // 调用写接口，指定写入的内容、大小等
  Status status = DoWrite(new_lba_range, lba_offset, content.data(),
                          content.size(), true, false, nullptr, false,
                          NoFIOEngineSource::Compaction);
  if (!status.ok())
    return status;
  // set metadata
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
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table header size %lu\n", content.size());
        return Status::Corruption("bad encoded SSTable header");
      }
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if (size == 0 || size > content.size() || count == 0) {
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table SIZE %lu COUNT %lu \n", size, count);
        return Status::Corruption("bad encoded SSTable index");
      }
      NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
      *iterator = new SSTableIndexCompressed(icmp->user_comparator(), data, size, count, meta->LBAInfo.lba_start_ * this->lba_size_, this->lba_size_, false);
      if (!(*iterator)->ok()) {
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt index while creating cache iterator\n");
        return (*iterator)->status();
      }
    }else{
      NOFDB_LOG_ERROR("WriteSSTable: index_cache only support encoding\n");
      return status;
    }
  }

  NOFDB_LOG_INFO("WriteSSTable end\n");
  return status;
}


Status NoFDBLNSSTable::WriteSSTable(const Slice& content, SSMetaData* meta, uint8_t writer, std::vector<NoFIORequest*>* batch_ios, bool is_submit,
                                    const InternalKeyComparator* icmp, SSTableIndexCompressed** iterator){
  NOFDB_LOG_INFO("LN WriteSSTable start: level %lu file %lu\n", meta->level, this->sstable_allocator_->SpaceAvailable(meta->level));
  if(NoFDBConfig::calculate_write_amplification){
    this->_compaction_write_bytes.fetch_add(content.size(), std::memory_order_seq_cst);
  }
  // The callee has to check beforehand if there is enough space.
  // level has been specified?
  if (!this->sstable_allocator_->SpaceAvailable(meta->level)) 
  {
    NOFDB_LOG_ERROR("ERROR: Writing LN SSTable: insufficient LBA space\n");
    return Status::NoSpace();
  }

  std::pair<uint64_t, uint64_t> new_lba_range;
  uint64_t lba_offset;
  NOFDB_LOG_INFO("LN WriteSSTable alloc begin\n");
  this->sstable_allocator_->AllocateSSTableAddr(meta->level, new_lba_range);
  NOFDB_LOG_INFO("LN WriteSSTable alloc end\n");
  #ifdef PRINT_CONTENT
  std::cout << "--> LN WriteSSTable() function: " << std::endl;
  std::cout << "    free sstable count of this level after allocated: " << this->sstable_allocator_->GetSpaceAvailableInFiles(meta->level) << std::endl;
  #endif
  // 调用写接口，指定写入的内容、大小等
  NOFDB_LOG_INFO("LN WriteSSTable Dowrite begin\n");
  Status status = DoWrite(new_lba_range, lba_offset, content.data(),
                          content.size(), true, true, batch_ios, is_submit,
                          NoFIOEngineSource::Compaction);
  NOFDB_LOG_INFO("LN WriteSSTable Dowrite end\n");
  if (!status.ok())
    return status;
  // set metadata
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
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table header size %lu\n", content.size());
        return Status::Corruption("bad encoded SSTable header");
      }
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if (size == 0 || size > content.size() || count == 0) {
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table SIZE %lu COUNT %lu \n", size, count);
        return Status::Corruption("bad encoded SSTable index");
      }
      NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
      *iterator = new SSTableIndexCompressed(icmp->user_comparator(), data, size, count, meta->LBAInfo.lba_start_ * this->lba_size_, this->lba_size_, false);
      if (!(*iterator)->ok()) {
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt index while creating cache iterator\n");
        return (*iterator)->status();
      }
    }else{
      NOFDB_LOG_ERROR("WriteSSTable: index_cache only support encoding\n");
      return status;
    }
  }

  NOFDB_LOG_INFO("WriteSSTable end\n");
  return status;
}

Status NoFDBLNSSTable::WriteSSTable(const Slice& content, SSMetaData* meta, const InternalKeyComparator* icmp, SSTableIndexCompressed** iterator){
  return WriteSSTable(content, meta, 0, icmp, iterator);
}

Status NoFDBLNSSTable::WriteSSTable(const Slice& content, SSMetaData* meta, std::vector<NoFIORequest*>* batch_ios, bool is_submit, const InternalKeyComparator* icmp, SSTableIndexCompressed** iterator){
  return WriteSSTable(content, meta, 0, batch_ios ,is_submit, icmp, iterator);
}

// TODO: this is better than locking around the entire read, but we have to
// investigate the performance.
uint8_t NoFDBLNSSTable::request_read_queue() 
{
  uint8_t picked_reader = NoFDBConfig::number_of_concurrent_LN_readers;
  mutex_.Lock();
  for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_LN_readers; i++) 
  {
    if (read_queue_[i] == 0) 
    {
      picked_reader = i;
      break;
    }
  }
  while (picked_reader >= NoFDBConfig::number_of_concurrent_LN_readers) 
  {
    cv_.Wait();
    for (uint8_t i = 0; i < NoFDBConfig::number_of_concurrent_LN_readers;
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

void NoFDBLNSSTable::release_read_queue(uint8_t reader) 
{
  mutex_.Lock();
  assert(reader < NoFDBConfig::number_of_concurrent_LN_readers &&
         read_queue_[reader] != 0);
  read_queue_[reader] = 0;
  cv_.SignalAll();
  mutex_.Unlock();
}

Status NoFDBLNSSTable::ReadSSTable(Slice* sstable, const SSMetaData& meta) 
{
  Status s = Status::OK();
  // invalid metadata
  auto lba_space_range = this->sstable_allocator_->GetLbaUsedSpace();
  if (meta.LBAInfo.lba_start_ < lba_space_range.first || meta.LBAInfo.lba_start_ > lba_space_range.second || 
      meta.LBAInfo.lba_end_ > lba_space_range.second ||
      meta.LBAInfo.lba_offset_ > (lba_space_range.second - lba_space_range.first)) 
  {
    NOFDB_LOG_ERROR("ERROR: LN SSTable: Invalid metadata\n");
    return Status::Corruption("Invalid metadata");
  }

  sstable->clear();
  uint8_t readernr = request_read_queue();
  char* data = new char[meta.LBAInfo.lba_offset_ * this->lba_size_];
  
  // 1. 调用读取接口，传入起始地址、读入缓冲区等
  s = DoRead(std::pair<uint64_t, uint64_t>(meta.LBAInfo.lba_start_, meta.LBAInfo.lba_end_),
             meta.LBAInfo.lba_offset_,
             data, false, NoFIOEngineSource::User);
  // 这里需要阻塞，直到读到 sstable
  release_read_queue(readernr);
  // 2. 通过读入缓冲区 data 创建 Slice；
  if (!s.ok()) 
  {
    NOFDB_LOG_ERROR("ERROR: LN SSTable: failed reading LN table %lu at location %lu %lu\n",
                      meta.version_no, meta.LBAInfo.lba_start_, meta.LBAInfo.lba_offset_);
    delete[] data;
    // exit(-1);
    return Status::Corruption();
  }
  *sstable = Slice(data, meta.LBAInfo.lba_offset_ * this->lba_size_);
  return s;
}

Status NoFDBLNSSTable::GetReadSSTables(Slice* sstable, const std::vector<SSMetaData*>& sstable_metas){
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
      NOFDB_LOG_ERROR("ERROR: LN SSTable: Invalid metadata\n");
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
      NOFDB_LOG_ERROR("ERROR: LN SSTable: failed reading L0 table %lu at location %lu %lu\n", meta.version_no, meta.LBAInfo.lba_start_, meta.LBAInfo.lba_offset_);
      spdk_dma_free(data);
      return Status::Corruption();
    }
    sstable[i] = Slice(data, meta.LBAInfo.lba_offset_ * this->lba_size_);
  }
  NOFDB_LOG_INFO("GetReadSSTables end\n");
  return status;
}

Iterator* NoFDBLNSSTable::NewIterator(const SSMetaData& meta,
                                      const Comparator* cmp) 
{
  Status s;
  Slice sstable;
  s = ReadSSTable(&sstable, meta);
  if (!s.ok()) 
  {
    return nullptr;
  }
  char* data = (char*)sstable.data();
  if (NoFDBConfig::use_sstable_encoding) 
  {
    uint64_t size = DecodeFixed64(data);
    uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
    if (size == 0) {
      NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table SIZE %lu COUNT %lu \n",
                      size, count);
    }
    return new SSTableIteratorCompressed(cmp, data, size, count);
  } 
  else 
  {
    uint64_t count = DecodeFixed64(data);
    return new SSTableIterator(data, sstable.size(), (size_t)count,
                               &NoFDBEncoding::ParseNextNonEncoded, cmp);
  }
}

Iterator* NoFDBLNSSTable::NewIteratorForIndexCache(const SSMetaData& meta, const Comparator* cmp){
  NOFDB_LOG_INFO("NewIteratorForIndexCache start\n");
  Status status;
  Slice sstable;
  NOFDB_LOG_INFO("NewIteratorForIndexCache ReadSSTable start\n");
  status = ReadSSTable(&sstable, meta);
  NOFDB_LOG_INFO("NewIteratorForIndexCache ReadSSTable end\n");
  if (!status.ok()) {
    NOFDB_LOG_ERROR("ERROR: LN SSTable: Failed reading LN\n");
    return nullptr;
  }
  char* data = (char*)sstable.data();
  if (NoFDBConfig::use_sstable_encoding){
    uint64_t size = DecodeFixed64(data);
    uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
    if (size == 0) {
      NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt table SIZE %lu COUNT %lu \n", size, count);
    }
    NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
    return new SSTableIndexCompressed(cmp, data, size, count, meta.LBAInfo.lba_start_ * this->lba_size_, this->lba_size_);
  }else{
    NOFDB_LOG_ERROR("NewIteratorForIndexCache only support encoding\n");
    return nullptr;
  }
  NOFDB_LOG_INFO("NewIteratorForIndexCache end\n");
}

Status NoFDBLNSSTable::GetNewIterators(const Comparator* cmp, const std::vector<SSMetaData*>& sstable_metas, std::vector<Iterator*>& get_iterators){
  NOFDB_LOG_INFO("GetNewIterators start\n");
  Status status = Status::OK();
  uint64_t counts = sstable_metas.size();
  Slice sstable[counts];
  NOFDB_LOG_INFO("NewIterator ReadSSTable start\n");
  status = GetReadSSTables(sstable, sstable_metas);
  NOFDB_LOG_INFO("NewIterator ReadSSTable end\n");
  if(!status.ok()){
    NOFDB_LOG_ERROR("ERROR: LN SSTable: Failed reading L0\n");
    return Status::IOError();
  }
  for(uint64_t i = 0; i < counts; i++){
    char* data = (char*)sstable[i].data();
    if(NoFDBConfig::use_sstable_encoding){
      uint64_t size = DecodeFixed64(data);
      uint64_t count = DecodeFixed64(data + sizeof(uint64_t));
      if(size == 0){
        NOFDB_LOG_ERROR("ERROR: LN SSTable: Reading corrupt L0 header %lu %lu \n", size, count);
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

Status NoFDBLNSSTable::Get(const InternalKeyComparator& icmp,
                           const Slice& key_ptr, std::string* value_ptr,
                           const SSMetaData& meta, EntryStatus* status) {
  Iterator* it = NewIterator(meta, icmp.user_comparator());
  if (it == nullptr) 
  {
    NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt iterator\n");
    return Status::Corruption();
  }
  it->Seek(key_ptr);
  if (it->Valid()) 
  {
    ParsedInternalKey parsed_key;
    if (!ParseInternalKey(it->key(), &parsed_key, false).ok()) 
    {
      NOFDB_LOG_ERROR("ERROR: LN SSTable: Corrupt key found\n");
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
  }
  return Status::OK();
}

Status NoFDBLNSSTable::BatchRead(const std::pair<uint64_t, uint64_t>& lba_max_range, const uint64_t& lba_offset, char* data, bool is_complete){
  Status status = Status::OK();
  NoFIORequest batch_io;
  batch_io.buffer = data;
  batch_io.offset = lba_max_range.first * this->lba_size_;
  batch_io.len = lba_offset * this->lba_size_;
  batch_io.source = NoFIOEngineSource::Compaction;
  std::vector<NoFIORequest> batch_submit;
  batch_submit.push_back(batch_io);
  this->nof_client_->submit_local_read_batch(batch_submit);
  if(is_complete){
    this->nof_client_->wait_local_batch();
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
