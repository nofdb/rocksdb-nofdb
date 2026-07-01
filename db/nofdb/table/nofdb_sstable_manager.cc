#include "db/nofdb/table/nofdb_sstable_manager.h"

#include <cassert>
#include <iostream>
#include <string>

#include "db/nofdb/utils/nofdb_logger.h"

namespace ROCKSDB_NAMESPACE {

NoFDBSSTableManager::NoFDBSSTableManager(
    const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info)
    : sstable_level_(), sstable_allocator_(nullptr), whoami_(whoami),
      device_info_(info) {}

NoFDBSSTableManager::~NoFDBSSTableManager() {
  NOFDB_LOG_DEBUG("Deleting SSTable manager\n");

  for (size_t i = 0; i < sstable_level_.size(); i++) {
    delete sstable_level_[i];
    sstable_level_[i] = nullptr;
  }

  sstable_allocator_->Unref();
}

Status NoFDBSSTableManager::InitManager() {
  Status s = Status::OK();
  sstable_allocator_ = NoFDBSSTableAllocator::NewNoFDBSSTableAllocator(
      device_info_,
      whoami_ * NoFDBConfig::lba_capacity + NoFDBConfig::lba_space_start,
      (whoami_ + 1) * NoFDBConfig::lba_capacity);
  sstable_allocator_->Ref();

  s = sstable_allocator_->InitAllocator();
  if (!s.ok()) {
    NOFDB_LOG_ERROR(
        "ERROR: Initializing SSTable Manager: init allocator failed\n");
    exit(-1);
  }

  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    sstable_level_[i] =
        new NoFDBL0SSTable(whoami_, device_info_, sstable_allocator_);
  }
  sstable_level_[NoFDBConfig::lower_concurrency] =
      new NoFDBLNSSTable(whoami_, device_info_, sstable_allocator_);

  return s;
}

NoFDBSSTableAllocator* NoFDBSSTableManager::GetSSTableAllocator() {
  return sstable_allocator_;
}

Status NoFDBSSTableManager::Recover(const std::string& recovery_data,
                                    const uint64_t* level_used_block_nums) {
  return sstable_allocator_->DecodeFreeLBAsFrom(recovery_data,
                                                level_used_block_nums);
}

std::string NoFDBSSTableManager::GetRecoveryData() {
  return sstable_allocator_->EncodeFreeLBAs();
}

double NoFDBSSTableManager::GetFractionFilled(const uint8_t level) const {
  assert(level < NoFDBConfig::level_count);
  return sstable_allocator_->GetSpaceFilledFraction(level);
}

bool NoFDBSSTableManager::EnoughSpaceAvailable(const uint8_t level,
                                               const Slice& slice) const {
  (void)slice;
  assert(level < NoFDBConfig::level_count);
  return sstable_allocator_->SpaceAvailable(level);
}

NoFDBL0SSTable* NoFDBSSTableManager::GetL0SSTable(
    uint8_t parallel_number) const {
  assert(parallel_number < NoFDBConfig::lower_concurrency);
  return static_cast<NoFDBL0SSTable*>(sstable_level_[parallel_number]);
}

Status NoFDBSSTableManager::DeleteL0Table(
    const std::vector<SSMetaData*>& metas_to_delete,
    std::vector<SSMetaData*>& remaining_metas) const {
  (void)remaining_metas;
#ifdef PRINT_CONTENT
  std::cout << "To delete metas: " << std::endl;
  for (size_t i = 0; i < metas_to_delete.size(); i++) {
    std::cout << "m.level: " << static_cast<unsigned int>(metas_to_delete[i]->level)
              << ", m.LBAInfo.start: " << metas_to_delete[i]->LBAInfo.lba_start_
              << std::endl;
  }
  std::cout << std::endl;
#endif

  Status s = Status::OK();
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    std::vector<SSMetaData*> metas_tmp;
    for (auto& m : metas_to_delete) {
      if (m->L0.parallel_no == i) {
        metas_tmp.push_back(m);
      }
    }
    if (metas_tmp.empty()) {
      continue;
    }
    for (auto& m : metas_tmp) {
      s = static_cast<NoFDBL0SSTable*>(sstable_level_[i])
              ->DeleteSSTable(0, (*m));
      if (!s.ok()) {
        NOFDB_LOG_ERROR("ERROR: Deleting L0 SSTable for thread %lu\n", i);
        return s;
      }
    }
  }
  return s;
}

double NoFDBSSTableManager::GetFractionFilledL0(
    const uint8_t parallel_number) const {
  (void)parallel_number;
  return sstable_allocator_->GetSpaceFilledFraction(0);
}

uint64_t NoFDBSSTableManager::SpaceRemainingInBytesL0(
    uint8_t parallel_number) const {
  (void)parallel_number;
  return sstable_allocator_->GetSpaceAvailableInBytes(0);
}

uint64_t NoFDBSSTableManager::SpaceRemainingL0(uint8_t parallel_number) const {
  (void)parallel_number;
  return sstable_allocator_->GetSpaceAvailableInBlocks(0);
}

Status NoFDBSSTableManager::DeleteLNTable(const uint8_t level,
                                          const SSMetaData& meta) const {
  if (level == 0 || level != meta.level) {
    NOFDB_LOG_ERROR("Error: Deleting LN SSTable : invalid level\n");
    return Status::InvalidArgument();
  }
  return sstable_level_[NoFDBConfig::lower_concurrency]->DeleteSSTable(level,
                                                                       meta);
}

uint64_t NoFDBSSTableManager::SpaceRemainingInBytesLN(
    const uint8_t& level) const {
  return sstable_allocator_->GetSpaceAvailableInBytes(level);
}

uint64_t NoFDBSSTableManager::SpaceRemainingLN(const uint8_t& level) const {
  return SpaceRemainingInBytesLN(level) / sstable_allocator_->GetLbaSize();
}

void* NoFDBSSTableManager::AllocateSPDKDMAZmalloc(size_t size, size_t align,
                                                  uint64_t* unused) {
  return sstable_allocator_->AllocateSPDKDMAZmalloc(size, align, unused);
}

void NoFDBSSTableManager::CollectSPDKDMA(void* buf) {
  return sstable_allocator_->CollectSPDKDMA(buf);
}

uint64_t NoFDBSSTableManager::GetBytesInLevel(
    const std::vector<SSMetaData*>& metas) {
  uint64_t total = 0;
  for (const auto& meta : metas) {
    total += meta->LBAInfo.lba_count_ * sstable_allocator_->GetLbaSize();
  }
  return total;
}

std::vector<NoFDBDiagnostics> NoFDBSSTableManager::IODiagnostics() {
  std::vector<NoFDBDiagnostics> diags;
  for (size_t i = 0; i < NoFDBConfig::lower_concurrency; i++) {
    NoFDBDiagnostics diag_l0 = sstable_level_[i]->GetDiagnostics();
    diag_l0.name_ = "L0-" + std::to_string(i);
    diags.push_back(diag_l0);
  }
  NoFDBDiagnostics diag_ln =
      sstable_level_[NoFDBConfig::lower_concurrency]->GetDiagnostics();
  diag_ln.name_ = "LN";
  diags.push_back(diag_ln);

  return diags;
}

std::string NoFDBSSTableManager::LayoutDivisionString() {
  return sstable_allocator_->DisplayAllocatorInfo();
}

TimingCounter NoFDBSSTableManager::GetFlushPreparePerfCounter() {
  TimingCounter c = GetL0SSTable(0)->GetFlushPreparePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) {
    c += GetL0SSTable(i)->GetFlushPreparePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushMergePerfCounter() {
  TimingCounter c = GetL0SSTable(0)->GetFlushMergePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) {
    c += GetL0SSTable(i)->GetFlushMergePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushWritePerfCounter() {
  TimingCounter c = GetL0SSTable(0)->GetFlushWritePerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) {
    c += GetL0SSTable(i)->GetFlushWritePerfCounter();
  }
  return c;
}

TimingCounter NoFDBSSTableManager::GetFlushFinishPerfCounter() {
  TimingCounter c = GetL0SSTable(0)->GetFlushFinishPerfCounter();
  for (size_t i = 1; i < NoFDBConfig::lower_concurrency; i++) {
    c += GetL0SSTable(i)->GetFlushFinishPerfCounter();
  }
  return c;
}

size_t NoFDBSSTableManager::FindSSTableIndex(
    const Comparator* cmp, const std::vector<SSMetaData*>& ss,
    const Slice& key) {
  return FindSSTableIndexByUserKey(cmp, ss, ExtractUserKey(key));
}

size_t NoFDBSSTableManager::FindSSTableIndexByUserKey(
    const Comparator* cmp, const std::vector<SSMetaData*>& ss,
    const Slice& user_key) {
  size_t left = 0;
  size_t right = ss.size();
  while (left < right) {
    size_t mid = (left + right) / 2;
    const SSMetaData* m = ss[mid];
    if (cmp->Compare(m->largest.user_key(), user_key) < 0) {
      left = mid + 1;
    } else {
      right = mid;
    }
  }
  return right;
}

std::optional<NoFDBSSTableManager*>
NoFDBSSTableManager::NewNoFDBSSTableManager(
    const node_id_t& whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info) {
  return new NoFDBSSTableManager(whoami, info);
}

}  // namespace ROCKSDB_NAMESPACE
