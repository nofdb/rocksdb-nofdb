#ifndef NOFDB_MANIFEST_H
#define NOFDB_MANIFEST_H

#include "db/nofdb/utils/nofdb_diagnostics.h"

#include "db/nofdb/wal/nofdb_committer.h"
#include "db/nofdb/space/nof_circle_log.h"
#include "db/nofdb/space/nof_log_status.h"
#include "db/nofdb/ref_counter.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBManifest : public RefCounter {
public:
  NoFDBManifest(const NOFLOG::DeviceInfo& info, const uint64_t min_lba, const uint64_t max_lba, NoFClient* nof_client);
  ~NoFDBManifest();
  Status NewManifest(const Slice& record);
  Status ReadManifest(std::string* manifest);
  Status SetCurrent();
  Status Recover();
  Status Reset();
  
private:
  Status RecoverLog();
  Status TryGetCurrent(uint64_t* start_manifest, uint64_t* end_manifest,
                       uint64_t* start_manifest_delete,
                       uint64_t* end_manifest_delete);
  Status TryParseCurrent(uint64_t slba, uint64_t* start_manifest,
                         uint64_t* end_manifest,
                         uint64_t* start_manifest_delete,
                         uint64_t* end_manifest_delete,
                         NofCommitReader& reader);
  Status ValidateManifestPointers() const;

  uint64_t _manifest_start;
  uint64_t _manifest_blocks;
  uint64_t _manifest_start_new;
  uint64_t _manifest_blocks_new;
  uint64_t _deleted_range_begin;
  uint64_t _deleted_range_blocks;

  NOFLOG::NOFCircleLog _log;
  NofCommitter _committer;

  const uint64_t _min_lba;
  const uint64_t _max_lba;
  const uint64_t _lba_size;
};

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_MANIFEST_H
