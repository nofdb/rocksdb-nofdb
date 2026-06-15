#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <numeric>
#include <set>
#include <string>
#include <vector>

#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "db/nofdb/utils/nofdb_diagnostics.h"

namespace ROCKSDB_NAMESPACE {

static void PrintPerfCounterHeader() {
  std::ostringstream out;
  std::string table_line(113, '-');
  out << table_line << "\n";
  out << std::left << std::setw(20) << "| name" << std::setw(15)
      << "| total (ops)" << std::setw(15) << "| sum (micros)" << std::setw(15)
      << "| min (micros)" << std::setw(15) << "| max (micros)" << std::setw(15)
      << "| avg (micros)" << std::setw(15) << "| StdDev (micros)"
      << "|\n";
  out << table_line << "\n";
  NOFDB_LOG_PERF("%s", out.str().data());
}

static void PrintPerfCounterRow(std::string name,
                                const TimingCounter& counter) {
  std::ostringstream out;
  name = "| " + name;
  out << std::left << std::setw(20) << name << std::fixed
      << std::setprecision(0) << std::left << "|" << std::right << std::setw(14)
      << counter.GetNum() << std::left << "|" << std::right << std::setw(14)
      << counter.GetSum() << std::left << "|" << std::right << std::setw(14)
      << counter.GetMin() << std::left << "|" << std::right << std::setw(14)
      << counter.GetMax() << std::fixed << std::setprecision(2) << std::left
      << "|" << std::right << std::setw(14) << counter.GetAvg() << std::left
      << "|" << std::right << std::setw(14) << counter.GetStandardDeviation()
      << "  |\n";
  NOFDB_LOG_PERF("%s", out.str().data());
}

static void PrintPerfCounterTail() {
  std::ostringstream out;
  std::string table_line(113, '-');
  out << table_line << "\n";
  NOFDB_LOG_PERF("%s", out.str().data());
}

static void PrintCounterTable(
    const std::vector<std::pair<std::string, const TimingCounter&>> counters) {
  PrintPerfCounterHeader();
  for (auto& counter : counters) {
    PrintPerfCounterRow(counter.first, counter.second);
  }
  PrintPerfCounterTail();
}

void NoFDBImpl::PrintCompactionStats() {
  NOFDB_LOG_PERF("==== Background polling service ====\n");
  if (background_service_ == nullptr) {
    NOFDB_LOG_PERF("background service: not initialized\n");
    return;
  }

  const NoFDBBackgroundRuntimeStats stats =
      background_service_->SnapshotRuntimeStats();
  std::ostringstream out;
  out << "worker_idle_loops: " << stats.worker_idle_loops << "\n";
  out << "worker_task_steps: " << stats.worker_task_steps << "\n";
  for (size_t i = 0; i < NoFDBBackgroundRuntimeStats::kTaskKindCount; ++i) {
    const NoFDBBackgroundTaskKind kind =
        static_cast<NoFDBBackgroundTaskKind>(i);
    const NoFDBBackgroundTaskKindSnapshot& task = stats.task[i];
    out << NoFDBBackgroundTaskKindName(kind)
        << ": allocated=" << task.allocated
        << " enqueued=" << task.enqueued
        << " dequeued=" << task.dequeued
        << " completed=" << task.completed
        << " failed=" << task.failed
        << " released=" << task.released
        << " queue_full=" << task.queue_full
        << " max_queue_depth=" << task.max_queue_depth << "\n";
  }
  out << "metadata commits:\n";
  for (size_t i = 0; i < NoFDBBackgroundRuntimeStats::kTaskKindCount; ++i) {
    const NoFDBBackgroundTaskKind kind =
        static_cast<NoFDBBackgroundTaskKind>(i);
    const NoFDBBackgroundCommitKindSnapshot& commit = stats.commit[i];
    if (commit.enqueued == 0 && commit.applied == 0 &&
        commit.failed == 0) {
      continue;
    }
    const uint64_t avg_ns =
        commit.applied == 0 ? 0 : commit.latency_ns_sum / commit.applied;
    out << NoFDBBackgroundTaskKindName(kind)
        << ": enqueued=" << commit.enqueued
        << " applied=" << commit.applied
        << " failed=" << commit.failed
        << " avg_latency_ns=" << avg_ns
        << " max_latency_ns=" << commit.latency_ns_max << "\n";
  }
  NOFDB_LOG_PERF("%s", out.str().data());
}

void NoFDBImpl::PrintSSTableStats() {
  NOFDB_LOG_PERF("====  SSTable layout ====\n");
  NOFDB_LOG_PERF("%s", versions_->DebugString().data());
}

void NoFDBImpl::PrintWALStats() {
  NOFDB_LOG_PERF("====  WAL stats ====\n");
  PrintCounterTable({{"Put total", put_total_},
                     {"Put WAL", put_wal_},
                     {"Put mem", put_mem_},
                     {"Put slow", put_slowdown_},
                     {"Put wflush", put_wait_on_flush_},
                     {"Put wl0", put_wait_on_forced_l0_},
                     {"Put wwal", put_wait_on_WAL_},
                     {"Put cmem", put_create_new_mem_}});
  for (size_t i = 0; i < foreground_wal_managers_.size(); i++) {
    if (foreground_wal_managers_[i] == nullptr) {
      continue;
    }
    std::ostringstream out;
    out << "====  foreground WAL manager " << i << " ====\n";
    NOFDB_LOG_PERF("%s", out.str().data());
    std::vector<std::pair<std::string, const TimingCounter>> wal_stats =
        foreground_wal_managers_[i]->GetAdditionalWALStatistics();
    std::vector<std::pair<std::string, const TimingCounter&>> wal_stats_ref;
    for (auto& p : wal_stats) {
      wal_stats_ref.push_back({p.first, p.second});
    }
    PrintCounterTable(wal_stats_ref);
  }
}

static void PrintIOColumn(const NoFDBDiagnostics& diag) {
  std::ostringstream out;
  out << std::left << std::setw(10) << diag.name_ << std::right << std::setw(15)
      << diag.append_operations_counter_ << std::setw(25) << diag.bytes_written_
      << std::setw(15) << diag.read_operations_counter_ << std::setw(25)
      << diag.bytes_read_ << std::setw(16) << diag.zones_erased_counter_
      << "\n";
  NOFDB_LOG_PERF("%s", out.str().data());
}

static void AddToJSONHotZoneStream(const NoFDBDiagnostics& diag,
                                   std::ostringstream& erased,
                                   std::ostringstream& append) {
  for (uint64_t r : diag.zones_erased_) {
    erased << r << ",";
  }
  for (uint64_t a : diag.append_operations_) {
    append << a << ",";
  }
}

void NoFDBImpl::PrintIODistrStats() {
  NOFDB_LOG_PERF("==== raw IO metrics ==== \n");
  std::ostringstream out;
  out << std::left << std::setw(10) << "Metric " << std::right << std::setw(15)
      << "Append (ops)" << std::setw(25) << "Written (Bytes)" << std::setw(15)
      << "Read (ops)" << std::setw(25) << "Read (Bytes)" << std::setw(16)
      << "Reset (zones)"
      << "\n";
  out << std::setfill('-') << std::setw(107) << "\n" << std::setfill(' ');
  struct NoFDBDiagnostics totaldiag = {.name_ = "Total",
                                       .bytes_written_ = 0,
                                       .append_operations_counter_ = 0,
                                       .bytes_read_ = 0,
                                       .read_operations_counter_ = 0,
                                       .zones_erased_counter_ = 0};
  NOFDB_LOG_PERF("%s", out.str().data());
  std::ostringstream hotzones_reset;
  std::ostringstream hotzones_append;
  hotzones_reset << "[";
  hotzones_append << "[";
  {
    std::vector<NoFDBDiagnostics> diags = ss_manager_->IODiagnostics();
    for (auto& diag : diags) {
      PrintIOColumn(diag);
      totaldiag.bytes_written_ += diag.bytes_written_;
      totaldiag.append_operations_counter_ += diag.append_operations_counter_;
      totaldiag.bytes_read_ += diag.bytes_read_;
      totaldiag.read_operations_counter_ += diag.read_operations_counter_;
      totaldiag.zones_erased_counter_ += diag.zones_erased_counter_;
      AddToJSONHotZoneStream(diag, hotzones_reset, hotzones_append);
    }
  }
  PrintIOColumn(totaldiag);
  out.clear();
  out << std::setfill('_') << std::setw(107) << "\n" << std::setfill(' ');
  if (print_io_heat_stats_) {
    out << "=== Hot zones as a raw list === \n";
    out << hotzones_reset.str() << "]\n";
    out << hotzones_append.str() << "]\n";
  }
  NOFDB_LOG_PERF("%s", out.str().data());
}

void NoFDBImpl::PrintStats() {
  if (print_compaction_stats_) {
    PrintCompactionStats();
  }
  if (print_ss_stats_) {
    PrintSSTableStats();
  }
  if (print_wal_stats_) {
    PrintWALStats();
  }
  if (print_io_stats_) {
    PrintIODistrStats();
  }
}
}  // namespace ROCKSDB_NAMESPACE
