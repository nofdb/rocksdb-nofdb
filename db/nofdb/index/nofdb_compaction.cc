#include "db/nofdb/index/nofdb_compaction.h"

#include <numeric>

#include "db/nofdb/background/nofdb_compaction_plan.h"
#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/index/nofdb_version_set.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

NoFDBCompaction::NoFDBCompaction(NoFDBVersionSet* vset, uint8_t first_level)
    : first_level_(first_level),
      vset_(vset),
      version_(nullptr),
      busy_(false) {}

NoFDBCompaction::~NoFDBCompaction() 
{
  if (version_ != nullptr) {
    version_->Unref();
  }
}

Status NoFDBCompaction::ExportPlan(NoFDBCompactionPlan* plan) const {
  if (plan == nullptr) {
    return Status::InvalidArgument("NoFDB compaction plan output is null");
  }
  plan->Reset();
  plan->SetLevels(first_level_);
  plan->SetBusy(busy_);
  if (busy_ || targets_[0].empty()) {
    return Status::Busy("NoFDB compaction candidate is busy");
  }
  if (version_ == nullptr) {
    return Status::InvalidArgument("NoFDB compaction candidate has no version");
  }

  *(plan->mutable_inputs(0)) = targets_[0];
  *(plan->mutable_inputs(1)) = targets_[1];
  *(plan->mutable_grandparents()) = grandparents_;
  InternalKey smallest;
  InternalKey largest;
  vset_->GetRange2(targets_[0], targets_[1], &smallest, &largest);
  plan->SetRange(smallest, largest);
  plan->SetVersionRef(version_);
  plan->SetTrivialMove(IsTrivialMove());
  return Status::OK();
}

static uint64_t LbasInSSTables(const std::vector<SSMetaData*>& ss) 
{
  return std::accumulate(ss.begin(), ss.end(), 0,
                         [](int64_t sum, SSMetaData* sstable) {
                           return sum + sstable->LBAInfo.lba_count_;
                         });
}

static uint64_t MaxGrandParentOverlapBytes(uint64_t lba_size) 
{
  return NoFDBConfig::compaction_max_grandparents_overlapping_tables *
         (((NoFDBConfig::max_bytes_sstable_ln + lba_size - 1) / lba_size) *
          lba_size);
}

bool NoFDBCompaction::IsTrivialMove() const 
{
  NOFDB_LOG_INFO("IsTrivialMove targets_[0].size() %lu, targets_[1].size() %lu, LbasInSSTables(grandparents_) %lu\n", targets_[0].size(), targets_[1].size(), LbasInSSTables(grandparents_));
  // A move is trivial if it requires no merging in the next level.
  // Unlesss, a move has many impacts on grandparents (level + 2), requiring
  // high costs later.
  return targets_[0].size() == 1 && targets_[1].size() == 0 &&
         LbasInSSTables(grandparents_) <=
             MaxGrandParentOverlapBytes(vset_->lba_size_);
}

}  // namespace ROCKSDB_NAMESPACE
