#include "db/nofdb/io/nof_io_engine_stats.h"

#ifdef NOFDB_IO_ENGINE_BREAKDOWN_STATS

#include <atomic>

namespace {

using CounterArray =
    std::array<std::array<std::array<std::atomic<uint64_t>, 5>,
                          NoFIOEngineBreakdownStats::kSourceCount>,
               NoFIOEngineBreakdownStats::kDirectionCount>;

CounterArray g_counters{};

size_t DirectionIndex(NoFOpCode op_code) {
  return op_code == NoFOpCode::Read ? 1 : 0;
}

size_t SourceIndex(NoFIOEngineSource source) {
  const size_t index = static_cast<size_t>(source);
  if (index >= NoFIOEngineBreakdownStats::kSourceCount) {
    return static_cast<size_t>(NoFIOEngineSource::Unknown);
  }
  return index;
}

void SnapshotInto(NoFIOEngineBreakdownStats* out, bool reset) {
  for (size_t direction = 0; direction < NoFIOEngineBreakdownStats::kDirectionCount;
       ++direction) {
    for (size_t source = 0; source < NoFIOEngineBreakdownStats::kSourceCount;
         ++source) {
      NoFIOEngineCounter& dst = out->counters[direction][source];
      auto load_or_exchange = [reset](std::atomic<uint64_t>& value) {
        return reset ? value.exchange(0, std::memory_order_relaxed)
                     : value.load(std::memory_order_relaxed);
      };
      dst.submitted_ops = load_or_exchange(g_counters[direction][source][0]);
      dst.submitted_bytes = load_or_exchange(g_counters[direction][source][1]);
      dst.completed_ops = load_or_exchange(g_counters[direction][source][2]);
      dst.completed_bytes = load_or_exchange(g_counters[direction][source][3]);
      dst.failed_ops = load_or_exchange(g_counters[direction][source][4]);
    }
  }
}

}  // namespace

void NoFIOEngineRecordSubmit(NoFIOEngineSource source, NoFOpCode op_code,
                             uint64_t bytes) {
  const size_t direction = DirectionIndex(op_code);
  const size_t source_index = SourceIndex(source);
  g_counters[direction][source_index][0].fetch_add(1, std::memory_order_relaxed);
  g_counters[direction][source_index][1].fetch_add(bytes,
                                                   std::memory_order_relaxed);
}

void NoFIOEngineRecordCompletion(NoFIOEngineSource source, NoFOpCode op_code,
                                 uint64_t bytes, NoFOpAck ack) {
  const size_t direction = DirectionIndex(op_code);
  const size_t source_index = SourceIndex(source);
  g_counters[direction][source_index][2].fetch_add(1, std::memory_order_relaxed);
  g_counters[direction][source_index][3].fetch_add(bytes,
                                                   std::memory_order_relaxed);
  if (ack != NoFOpAck::Succeeded) {
    g_counters[direction][source_index][4].fetch_add(
        1, std::memory_order_relaxed);
  }
}

NoFIOEngineBreakdownStats NoFIOEngineSnapshotStats() {
  NoFIOEngineBreakdownStats stats;
  SnapshotInto(&stats, false);
  return stats;
}

NoFIOEngineBreakdownStats NoFIOEngineSnapshotAndResetStats() {
  NoFIOEngineBreakdownStats stats;
  SnapshotInto(&stats, true);
  return stats;
}

#endif  // NOFDB_IO_ENGINE_BREAKDOWN_STATS

const char* NoFIOEngineSourceName(NoFIOEngineSource source) {
  switch (source) {
    case NoFIOEngineSource::WAL:
      return "wal";
    case NoFIOEngineSource::Flush:
      return "flush";
    case NoFIOEngineSource::Compaction:
      return "compaction";
    case NoFIOEngineSource::Metadata:
      return "metadata";
    case NoFIOEngineSource::User:
      return "user";
    case NoFIOEngineSource::Other:
      return "other";
    case NoFIOEngineSource::Unknown:
    default:
      return "unknown";
  }
}

const char* NoFIOEngineDirectionName(NoFOpCode op_code) {
  return op_code == NoFOpCode::Read ? "read" : "write";
}
