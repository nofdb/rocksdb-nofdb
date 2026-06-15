#ifndef NOFDB_COMPACTION_H
#define NOFDB_COMPACTION_H

#include <array>
#include <vector>

#include "db/dbformat.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/meta/nofdb_metadata.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBCompactionPlan;
class NoFDBVersion;
class NoFDBVersionSet;

class NoFDBCompaction {
public:
  NoFDBCompaction(NoFDBVersionSet* vset, uint8_t first_level);
  ~NoFDBCompaction();

  Status ExportPlan(NoFDBCompactionPlan* plan) const;

  bool IsTrivialMove() const;

private:
  friend class NoFDBVersionSet;

  uint8_t first_level_;
  NoFDBVersionSet* vset_;
  NoFDBVersion* version_;
  std::array<std::vector<SSMetaData*>, 2U> targets_;
  std::vector<SSMetaData*> grandparents_;
  bool busy_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_COMPACTION_H
