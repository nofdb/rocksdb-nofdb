#include "db/nofdb/background/nofdb_compaction_plan.h"

#include <algorithm>
#include <utility>

#include "db/nofdb/index/nofdb_version.h"
#include "db/nofdb/nofdb_config_default.h"

namespace ROCKSDB_NAMESPACE {

NoFDBCompactionPlan::NoFDBCompactionPlan(
    NoFDBCompactionPlan&& other) noexcept {
  MoveFrom(&other);
}

NoFDBCompactionPlan& NoFDBCompactionPlan::operator=(
    NoFDBCompactionPlan&& other) noexcept {
  if (this != &other) {
    Reset();
    MoveFrom(&other);
  }
  return *this;
}

NoFDBCompactionPlan::~NoFDBCompactionPlan() { Reset(); }

void NoFDBCompactionPlan::Reset() {
  if (version_ != nullptr) {
    if (version_ref_lock_ != nullptr) {
      version_ref_lock_->lock();
    }
    version_->Unref();
    if (version_ref_lock_ != nullptr) {
      version_ref_lock_->unlock();
    }
    version_ = nullptr;
  }
  source_level_ = 0;
  output_level_ = 1;
  busy_ = false;
  trivial_move_ = false;
  for (auto& input : inputs_) {
    input.clear();
  }
  grandparents_.clear();
  smallest_.Clear();
  largest_.Clear();
}

bool NoFDBCompactionPlan::valid() const {
  return !busy_ && version_ != nullptr &&
         output_level_ < NoFDBConfig::level_count && !inputs_[0].empty();
}

const std::vector<SSMetaData*>& NoFDBCompactionPlan::inputs(
    uint8_t input_index) const {
  return inputs_[input_index];
}

uint64_t NoFDBCompactionPlan::input_count() const {
  return inputs_[0].size() + inputs_[1].size();
}

void NoFDBCompactionPlan::SetLevels(uint8_t source_level) {
  source_level_ = source_level;
  output_level_ = source_level + 1;
}

void NoFDBCompactionPlan::SetVersionRef(NoFDBVersion* version) {
  if (version_ == version) {
    return;
  }
  if (version_ref_lock_ != nullptr) {
    version_ref_lock_->lock();
  }
  if (version_ != nullptr) {
    version_->Unref();
  }
  version_ = version;
  if (version_ != nullptr) {
    version_->Ref();
  }
  if (version_ref_lock_ != nullptr) {
    version_ref_lock_->unlock();
  }
}

void NoFDBCompactionPlan::SetRange(const InternalKey& smallest,
                                   const InternalKey& largest) {
  smallest_ = smallest;
  largest_ = largest;
}

std::vector<SSMetaData*>* NoFDBCompactionPlan::mutable_inputs(
    uint8_t input_index) {
  return &inputs_[input_index];
}

void NoFDBCompactionPlan::MoveFrom(NoFDBCompactionPlan* other) {
  source_level_ = other->source_level_;
  output_level_ = other->output_level_;
  busy_ = other->busy_;
  trivial_move_ = other->trivial_move_;
  version_ = other->version_;
  version_ref_lock_ = other->version_ref_lock_;
  inputs_ = std::move(other->inputs_);
  grandparents_ = std::move(other->grandparents_);
  smallest_ = other->smallest_;
  largest_ = other->largest_;

  other->version_ = nullptr;
  other->version_ref_lock_ = nullptr;
  other->source_level_ = 0;
  other->output_level_ = 1;
  other->busy_ = false;
  other->trivial_move_ = false;
  other->smallest_.Clear();
  other->largest_.Clear();
}

}  // namespace ROCKSDB_NAMESPACE
