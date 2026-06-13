#ifndef NOF_IO_ENGINE_STATS_H
#define NOF_IO_ENGINE_STATS_H

#include <array>
#include <cstddef>
#include <cstdint>

#include "db/nofdb/io/nof_common.h"

struct NoFIOEngineCounter {
  uint64_t submitted_ops = 0;
  uint64_t submitted_bytes = 0;
  uint64_t completed_ops = 0;
  uint64_t completed_bytes = 0;
  uint64_t failed_ops = 0;
};

struct NoFIOEngineBreakdownStats {
  static constexpr size_t kSourceCount =
      static_cast<size_t>(NoFIOEngineSource::Count);
  static constexpr size_t kDirectionCount = 2;

  std::array<std::array<NoFIOEngineCounter, kSourceCount>, kDirectionCount>
      counters{};
};

const char* NoFIOEngineSourceName(NoFIOEngineSource source);
const char* NoFIOEngineDirectionName(NoFOpCode op_code);

#ifdef NOFDB_IO_ENGINE_BREAKDOWN_STATS
void NoFIOEngineRecordSubmit(NoFIOEngineSource source, NoFOpCode op_code,
                             uint64_t bytes);
void NoFIOEngineRecordCompletion(NoFIOEngineSource source, NoFOpCode op_code,
                                 uint64_t bytes, NoFOpAck ack);
NoFIOEngineBreakdownStats NoFIOEngineSnapshotStats();
NoFIOEngineBreakdownStats NoFIOEngineSnapshotAndResetStats();
#else
inline void NoFIOEngineRecordSubmit(NoFIOEngineSource, NoFOpCode, uint64_t) {}
inline void NoFIOEngineRecordCompletion(NoFIOEngineSource, NoFOpCode, uint64_t,
                                        NoFOpAck) {}
inline NoFIOEngineBreakdownStats NoFIOEngineSnapshotStats() { return {}; }
inline NoFIOEngineBreakdownStats NoFIOEngineSnapshotAndResetStats() {
  return {};
}
#endif

#endif  // NOF_IO_ENGINE_STATS_H
