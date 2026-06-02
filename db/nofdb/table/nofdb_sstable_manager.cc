#include "db/nofdb/table/nofdb_sstable_manager.h"

#include <iomanip>
#include <iostream>
#include <map>

#include "db/nofdb/table/iterators/sstable_ln_iterator.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "table/internal_iterator.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "nofdb_sstable_manager.h"



namespace ROCKSDB_NAMESPACE 
{

// private
NoFDBSSTableManager::NoFDBSSTableManager(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info)
    : whoami_(whoami), device_info_(info)
{}

NoFDBSSTableManager::~NoFDBSSTableManager() 
{
  NOFDB_LOG_DEBUG("Deleting SSTable manager\n");
  
  for (size_t i = 0; i < sstable_level_.size(); i++) 
  {
    if (sstable_level_[i] != nullptr) 
      delete sstable_level_[i];
  }

  // allocator will be deleted automatically
  this->sstable_allocator_->Unref();
}

// TRACE: Init Manager
Status NoFDBSSTableManager::InitManager()
{
  Status s = Status::OK();
  // 1. create sstable allocator
  this->sstable_allocator_ = NoFDBSSTableAllocator::NewNoFDBSSTableAllocator(this->device_info_, whoami_ * NoFDBConfig::lba_capacity + NoFDBConfig::lba_space_start, (whoami_ + 1) * NoFDBConfig::lba_capacity);
  this->sstable_allocator_->Ref();
  // 2. allocator read LBA space and split it
  s = this->sstable_allocator_->InitAllocator();
  if (!s.ok())
  {
    NOFDB_LOG_ERROR("ERROR: Initializing SSTable Manager: init allocator failed\n");
    exit(-1);
  }

  // TRACE: Init SSTable
  // 3. init sstable_level_, to provide L0/LN SSTable interface for manager
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) 
  {
    sstable_level_[i] = new NoFDBL0SSTable(this->whoami_, this->device_info_, this->sstable_allocator_);
  }
  sstable_level_[NoFDBConfig::lower_concurrency] = new NoFDBLNSSTable(this->whoami_, this->device_info_, this->sstable_allocator_);

  return s;
}

NoFDBSSTableAllocator* NoFDBSSTableManager::GetSSTableAllocator()
{
  return this->sstable_allocator_;
}

Status NoFDBSSTableManager::Get(const uint8_t level,
                                const InternalKeyComparator& icmp,
                                const Slice& key_ptr, std::string* value_ptr,
                                const SSMetaData& meta,
                                EntryStatus* status) const 
{
  assert(level < NoFDBConfig::level_count);
  if (level == 0)
    return sstable_level_[meta.L0.parallel_no]->Get(icmp, key_ptr, value_ptr, meta, status);
  else
    return sstable_level_[NoFDBConfig::lower_concurrency]->Get(icmp, key_ptr, value_ptr, meta, status);
}

Status NoFDBSSTableManager::ReadSSTable(const uint8_t level, Slice* sstable,
                                        const SSMetaData& meta) const 
{
  assert(level < NoFDBConfig::level_count);
  if (level == 0)
    return sstable_level_[meta.L0.parallel_no]->ReadSSTable(sstable, meta);
  else
    return sstable_level_[NoFDBConfig::lower_concurrency]->ReadSSTable(sstable, meta);
}

// 返回的是 SSTableIterator
Iterator* NoFDBSSTableManager::GetLNIterator(const Slice& file_value,
                                             const Comparator* cmp) 
{
  std::pair<SSMetaData, uint8_t> decoded_iterator =
      LNIndexIterator::DecodeLNIterator(file_value);
  return NewIterator(decoded_iterator.second, decoded_iterator.first, cmp);
}

Iterator* NoFDBSSTableManager::NewIterator(const uint8_t level,
                                           const SSMetaData& meta,
                                           const Comparator* cmp) const 
{
  assert(level < NoFDBConfig::level_count);
  if (level == 0)
    return sstable_level_[meta.L0.parallel_no]->NewIterator(meta, cmp);
  else
    return sstable_level_[NoFDBConfig::lower_concurrency]->NewIterator(meta, cmp);
}

Iterator* NoFDBSSTableManager::NewIteratorForIndexCache(
    const uint8_t level, const SSMetaData& meta, const Comparator* cmp) const{
  assert(level < NoFDBConfig::level_count);
  if(level == 0){
    return sstable_level_[meta.L0.parallel_no]->NewIteratorForIndexCache(meta, cmp);
  }else{
    return sstable_level_[NoFDBConfig::lower_concurrency]->NewIteratorForIndexCache(meta, cmp);
  }
}

Status NoFDBSSTableManager::MergeGetNewIterator(
    const uint8_t level, const Comparator* cmp,
    const std::vector<SSMetaData*>& sstable_metas,
    std::vector<Iterator*>& get_iterators) const {
  assert(level < NoFDBConfig::level_count);
  if (level == 0){
    return sstable_level_[0]->GetNewIterators(cmp, sstable_metas, get_iterators);
  }else{
    return sstable_level_[NoFDBConfig::lower_concurrency]->GetNewIterators(cmp, sstable_metas, get_iterators);
  }
}

Status NoFDBSSTableManager::Recover(const std::string& recovery_data, const uint64_t* level_used_block_nums) 
{
  return this->sstable_allocator_->DecodeFreeLBAsFrom(recovery_data, level_used_block_nums);
}

std::string NoFDBSSTableManager::GetRecoveryData() 
{
  return this->sstable_allocator_->EncodeFreeLBAs();
}

NoFDBSSTableBuilder* NoFDBSSTableManager::NewNoFDBSSTableBuilder(
    const uint8_t level, SSMetaData* meta) const 
{
  assert(level < NoFDBConfig::level_count);

  // add: set level
  meta->level = level;

  if (level == 0) 
    return sstable_level_[meta->L0.parallel_no]->NewBuilder(meta);
  else if (level == 1) 
    return sstable_level_[NoFDBConfig::lower_concurrency]->NewBuilder(meta);
  else 
    return static_cast<NoFDBLNSSTable*>(sstable_level_[NoFDBConfig::lower_concurrency])->NewLNBuilder(meta);
}

// TRACE: Compaction L0 Copy SSTable
Status NoFDBSSTableManager::CopySSTable(const uint8_t level1,
                                        const uint8_t level2,
                                        const SSMetaData& meta,
                                        SSMetaData* new_meta) const 
{
  Status s = Status::OK();

  // // Read and copy
  // Slice original;
  // s = ReadSSTable(level1, &original, meta);
  // if (!s.ok() || original.size() == 0) {
  //   NOFDB_LOG_ERROR("ERROR: SSTable to be read can not be read or is empty");
  //   // Potential leaks need to be solved
  //   if (original.data()) 
  //   {
  //     delete[] original.data();
  //   }
  //   return s;
  // }
  *new_meta = SSMetaData::copy_simple(meta);
  // set new meta level
  new_meta->level = level2;

  // s = sstable_level_[level2]->WriteSSTable(original, new_meta);
  // delete[] original.data();
  return s;
}

double NoFDBSSTableManager::GetFractionFilled(const uint8_t level) const 
{
  assert(level < NoFDBConfig::level_count);

  return this->sstable_allocator_->GetSpaceFilledFraction(level);
}

bool NoFDBSSTableManager::EnoughSpaceAvailable(const uint8_t level,
                                               const Slice& slice) const 
{
  assert(level < NoFDBConfig::level_count);
  
  // return (this->sstable_allocator_->GetSpaceAvailableFraction > 0);
  return (this->sstable_allocator_->SpaceAvailable(level));
}

NoFDBL0SSTable* NoFDBSSTableManager::GetL0SSTable(uint8_t parallel_number) const 
{
  assert(parallel_number < NoFDBConfig::lower_concurrency);
  return static_cast<NoFDBL0SSTable*>(sstable_level_[parallel_number]);
}

// TRACE: Flush Mem -> L0
Status NoFDBSSTableManager::FlushMemTable(NoFDBMemtable* mem,
                                          std::vector<SSMetaData>& metas,
                                          uint8_t parallel_number,
                                          Env* env) const{
  assert(parallel_number < NoFDBConfig::lower_concurrency);
  return GetL0SSTable(parallel_number)->FlushMemTable(mem, metas, parallel_number, env);
}

Status NoFDBSSTableManager::FlushMemTable(NoFDBMemtable* mem, std::vector<SSMetaData>& metas, uint8_t parallel_number,
                                          Env* env, const InternalKeyComparator* icmp, std::vector<SSTableIndexCompressed*>& iterators) const{
  assert(parallel_number < NoFDBConfig::lower_concurrency);
  return GetL0SSTable(parallel_number)->FlushMemTable(mem, metas, parallel_number, env, icmp, iterators);
}

Status NoFDBSSTableManager::DeleteL0Table(const std::vector<SSMetaData*>& metas_to_delete,
                                std::vector<SSMetaData*>& remaining_metas) const 
{
  #ifdef PRINT_CONTENT
  std::cout << "To delete metas: " << std::endl;
  for (size_t i = 0; i < metas_to_delete.size(); i++)
  {
    std::cout << "m.level: " << static_cast<unsigned int>(metas_to_delete[i]->level) << ", m.LBAInfo.start: " << metas_to_delete[i]->LBAInfo.lba_start_ << std::endl;
  }
  std::cout << std::endl;
  #endif

  Status s = Status::OK();
  // no use of remaining_metas
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++)
  {
    std::vector<SSMetaData*> metas_tmp;
    for (auto& m : metas_to_delete)
    {
      if (m->L0.parallel_no == i)
        metas_tmp.push_back(m);
    }
    // empty
    if (metas_tmp.size() == 0)
      continue;
    // delete metas that belong to the thread
    for (auto& m : metas_tmp)
    {
      s = static_cast<NoFDBL0SSTable*>(sstable_level_[i])->DeleteSSTable(0, (*m));
      if (!s.ok()) 
      {
        NOFDB_LOG_ERROR("ERROR: Deleting L0 SSTable for thread %lu\n", i);
        return s;
      }
    }
  }
  return s;
}

double NoFDBSSTableManager::GetFractionFilledL0(const uint8_t parallel_number) const 
{
  return this->sstable_allocator_->GetSpaceFilledFraction(0);
}

uint64_t NoFDBSSTableManager::SpaceRemainingInBytesL0(uint8_t parallel_number) const 
{
  return this->sstable_allocator_->GetSpaceAvailableInBytes(0);
}

uint64_t NoFDBSSTableManager::SpaceRemainingL0(uint8_t parallel_number) const 
{
  return this->sstable_allocator_->GetSpaceAvailableInBlocks(0);
}

Status NoFDBSSTableManager::DeleteLNTable(const uint8_t level,
                                          const SSMetaData& meta) const 
{
  if (level == 0 || level != meta.level) 
  {
    NOFDB_LOG_ERROR("Error: Deleting LN SSTable : invalid level\n");
    return Status::InvalidArgument();
  }
  return sstable_level_[NoFDBConfig::lower_concurrency]->DeleteSSTable(level, meta);
}

uint64_t NoFDBSSTableManager::SpaceRemainingInBytesLN(const uint8_t& level) const 
{
  // uint64_t ln_total_space_available_in_bytes = 0;
  // for (uint8_t i = 1; i < NoFDBConfig::level_count; i++)
  // {
  //   ln_total_space_available_in_bytes += this->sstable_allocator_->GetSpaceAvailableInBytes(i);
  // }
  // return ln_total_space_available_in_bytes;
  return this->sstable_allocator_->GetSpaceAvailableInBytes(level);
}

uint64_t NoFDBSSTableManager::SpaceRemainingLN(const uint8_t& level) const 
{
  // Manager doesn't sense the logical block size
  return SpaceRemainingInBytesLN(level) / this->sstable_allocator_->GetLbaSize();
}

void* NoFDBSSTableManager::AllocateSPDKDMAZmalloc(size_t size, size_t align, uint64_t *unused)
{
  return this->sstable_allocator_->AllocateSPDKDMAZmalloc(size, align, unused);
}

void NoFDBSSTableManager::CollectSPDKDMA(void *buf)
{
  return this->sstable_allocator_->CollectSPDKDMA(buf);
}

uint64_t NoFDBSSTableManager::GetBytesInLevel(const std::vector<SSMetaData*>& metas) 
{
  // Bytes is equal to all used lbas and the lba size
  uint64_t total = 0;
  for (const auto& meta : metas) {
    total += meta->LBAInfo.lba_count_ * this->sstable_allocator_->GetLbaSize();
  }
  return total;
}

std::vector<NoFDBDiagnostics> NoFDBSSTableManager::IODiagnostics() 
{
  std::vector<NoFDBDiagnostics> diags;
  // L0 diagnostics
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++)
  {
    NoFDBDiagnostics diag_l0 = sstable_level_[i]->GetDiagnostics();
    diag_l0.name_ = "L0-" + std::to_string(i);
    diags.push_back(diag_l0);
  }
  // LN diagnostics
  NoFDBDiagnostics diag_ln = sstable_level_[NoFDBConfig::lower_concurrency]->GetDiagnostics();
  diag_ln.name_ = "LN";
  diags.push_back(diag_ln);

  return diags;
}

std::string NoFDBSSTableManager::LayoutDivisionString() 
{
  return this->sstable_allocator_->DisplayAllocatorInfo();
}

TimingCounter NoFDBSSTableManager::GetFlushPreparePerfCounter() 
{
  TimingCounter c = GetL0SSTable(0)->GetFlushPreparePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) 
  {
    c += GetL0SSTable(i)->GetFlushPreparePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushMergePerfCounter() 
{
  TimingCounter c = GetL0SSTable(0)->GetFlushMergePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) 
  {
    c += GetL0SSTable(i)->GetFlushMergePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushWritePerfCounter() 
{
  TimingCounter c = GetL0SSTable(0)->GetFlushWritePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) 
  {
    c += GetL0SSTable(i)->GetFlushWritePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushFinishPerfCounter() 
{
  TimingCounter c = GetL0SSTable(0)->GetFlushFinishPerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) 
  {
    c += GetL0SSTable(i)->GetFlushFinishPerfCounter();
  }
  return c;
}

size_t NoFDBSSTableManager::FindSSTableIndex(const Comparator* cmp, 
                                             const std::vector<SSMetaData*>& ss, 
                                             const Slice& key) 
{
  // binary search for index
  size_t left = 0;
  size_t right = ss.size();
  while (left < right) {
    size_t mid = (left + right) / 2;
    const SSMetaData* m = ss[mid];
    if (cmp->Compare(m->largest.user_key(), ExtractUserKey(key)) < 0) 
    {
      left = mid + 1;
    } 
    else 
    {
      right = mid;
    }
  }
  return right;
}

// TRACE: Init Manager
std::optional<NoFDBSSTableManager*>
NoFDBSSTableManager::NewNoFDBSSTableManager(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo &info) 
{
  return new NoFDBSSTableManager(whoami, info);
}

}  // namespace ROCKSDB_NAMESPACE
