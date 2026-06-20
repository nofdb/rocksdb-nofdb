#include <chrono>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "db/dbformat.h"
#include "db/nofdb/background/nofdb_background_service.h"
#include "db/nofdb/background/nofdb_background_stats.h"
#include "db/nofdb/background/nofdb_background_task.h"
#include "db/nofdb/background/nofdb_reclaim_task.h"
#include "db/nofdb/foreground/nofdb_foreground_epoch.h"
#include "db/nofdb/foreground/nofdb_foreground_owner.h"
#include "db/nofdb/index/nofdb_version_edit.h"
#include "db/nofdb/io/nof_io_engine_stats.h"
#include "db/nofdb/memtable/nofdb_memtable.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/nofdb_impl.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

using Clock = std::chrono::steady_clock;

uint64_t NowMicros() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          Clock::now().time_since_epoch())
          .count());
}

size_t TaskIndex(NoFDBBackgroundTaskKind kind) {
  return NoFDBBackgroundTaskKindIndex(kind);
}

struct TaskDelta {
  uint64_t allocated = 0;
  uint64_t pool_exhausted = 0;
  uint64_t enqueued = 0;
  uint64_t dequeued = 0;
  uint64_t completed = 0;
  uint64_t failed = 0;
  uint64_t released = 0;
  uint64_t queue_full = 0;
  uint64_t max_queue_depth = 0;
};

struct RuntimeDelta {
  std::array<TaskDelta, NoFDBBackgroundRuntimeStats::kTaskKindCount> task{};
  uint64_t worker_idle_loops = 0;
  uint64_t worker_task_steps = 0;
};

TaskDelta DeltaTask(const NoFDBBackgroundTaskKindSnapshot& after,
                    const NoFDBBackgroundTaskKindSnapshot& before) {
  TaskDelta delta;
  delta.allocated = after.allocated - before.allocated;
  delta.pool_exhausted = after.pool_exhausted - before.pool_exhausted;
  delta.enqueued = after.enqueued - before.enqueued;
  delta.dequeued = after.dequeued - before.dequeued;
  delta.completed = after.completed - before.completed;
  delta.failed = after.failed - before.failed;
  delta.released = after.released - before.released;
  delta.queue_full = after.queue_full - before.queue_full;
  delta.max_queue_depth = after.max_queue_depth;
  return delta;
}

RuntimeDelta DeltaRuntime(const NoFDBBackgroundRuntimeStats& after,
                          const NoFDBBackgroundRuntimeStats& before) {
  RuntimeDelta delta;
  for (size_t i = 0; i < delta.task.size(); ++i) {
    delta.task[i] = DeltaTask(after.task[i], before.task[i]);
  }
  delta.worker_idle_loops = after.worker_idle_loops - before.worker_idle_loops;
  delta.worker_task_steps = after.worker_task_steps - before.worker_task_steps;
  return delta;
}

NoFIOEngineBreakdownStats DeltaIO(const NoFIOEngineBreakdownStats& after,
                                  const NoFIOEngineBreakdownStats& before) {
  NoFIOEngineBreakdownStats delta;
  for (size_t dir = 0; dir < NoFIOEngineBreakdownStats::kDirectionCount; ++dir) {
    for (size_t src = 0; src < NoFIOEngineBreakdownStats::kSourceCount; ++src) {
      const NoFIOEngineCounter& a = after.counters[dir][src];
      const NoFIOEngineCounter& b = before.counters[dir][src];
      NoFIOEngineCounter& d = delta.counters[dir][src];
      d.submitted_ops = a.submitted_ops - b.submitted_ops;
      d.submitted_bytes = a.submitted_bytes - b.submitted_bytes;
      d.completed_ops = a.completed_ops - b.completed_ops;
      d.completed_bytes = a.completed_bytes - b.completed_bytes;
      d.failed_ops = a.failed_ops - b.failed_ops;
    }
  }
  return delta;
}

uint64_t TotalCompletedBytes(const NoFIOEngineBreakdownStats& stats) {
  uint64_t total = 0;
  for (size_t dir = 0; dir < NoFIOEngineBreakdownStats::kDirectionCount; ++dir) {
    for (size_t src = 0; src < NoFIOEngineBreakdownStats::kSourceCount; ++src) {
      total += stats.counters[dir][src].completed_bytes;
    }
  }
  return total;
}

void PrintTaskMetrics(const RuntimeDelta& delta) {
  for (size_t i = 0; i < delta.task.size(); ++i) {
    const auto kind = static_cast<NoFDBBackgroundTaskKind>(i);
    const TaskDelta& t = delta.task[i];
    std::cout << "metric type=task kind=" << NoFDBBackgroundTaskKindName(kind)
              << " allocated=" << t.allocated
              << " pool_exhausted=" << t.pool_exhausted
              << " enqueued=" << t.enqueued
              << " dequeued=" << t.dequeued
              << " completed=" << t.completed
              << " failed=" << t.failed
              << " released=" << t.released
              << " queue_full=" << t.queue_full
              << " max_queue_depth=" << t.max_queue_depth << "\n";
  }
  std::cout << "metric type=worker idle_loops=" << delta.worker_idle_loops
            << " task_steps=" << delta.worker_task_steps << "\n";
}

void PrintIOMetrics(const NoFIOEngineBreakdownStats& stats,
                    uint64_t elapsed_us) {
  for (size_t dir = 0; dir < NoFIOEngineBreakdownStats::kDirectionCount; ++dir) {
    const NoFOpCode op_code = dir == 0 ? NoFOpCode::Write : NoFOpCode::Read;
    for (size_t src = 0; src < NoFIOEngineBreakdownStats::kSourceCount; ++src) {
      const auto source = static_cast<NoFIOEngineSource>(src);
      const NoFIOEngineCounter& c = stats.counters[dir][src];
      const double mib_s =
          elapsed_us == 0
              ? 0.0
              : (static_cast<double>(c.completed_bytes) /
                 (1024.0 * 1024.0)) /
                    (static_cast<double>(elapsed_us) / 1000000.0);
      std::cout << "metric type=io direction="
                << NoFIOEngineDirectionName(op_code)
                << " source=" << NoFIOEngineSourceName(source)
                << " submitted_ops=" << c.submitted_ops
                << " completed_ops=" << c.completed_ops
                << " submitted_bytes=" << c.submitted_bytes
                << " completed_bytes=" << c.completed_bytes
                << " failed_ops=" << c.failed_ops << " mib_s=" << std::fixed
                << std::setprecision(3) << mib_s << "\n";
    }
  }
}

struct ProgramOptions {
  std::string subtest = "t6a";
  std::string db_path = "/tmp/nofdb_t6_background_module";
  uint64_t thread_num = 1;
  uint64_t wal_buffer_size =
      NoFDBConfig::blocks_foreach_wal * NoFDBConfig::wal_block_size;
  uint64_t whoami = 0;
  uint64_t memtable_target_size_bytes =
      NoFDBConfig::level_sstable_max_size_in_bytes[0];
  uint64_t records_per_epoch = 65536;
  uint64_t value_size = 1024;
  uint64_t epoch_count = 4;
  uint64_t compaction_prepare_epochs = 48;
  uint64_t metadata_commit_count = 16;
  uint64_t duration_seconds = 20;
  uint64_t timeout_seconds = 120;
  std::vector<uint32_t> depths{1, 2, 4};
  bool force_fresh = true;
};

uint64_t ParseUint64(const char* value, const char* name) {
  char* end = nullptr;
  const uint64_t parsed = std::strtoull(value, &end, 10);
  if (end == value || *end != '\0') {
    std::cerr << "invalid integer for " << name << ": " << value << "\n";
    std::exit(2);
  }
  return parsed;
}

std::vector<uint32_t> ParseDepths(const std::string& input) {
  std::vector<uint32_t> result;
  size_t begin = 0;
  while (begin <= input.size()) {
    const size_t comma = input.find(',', begin);
    const std::string token =
        input.substr(begin, comma == std::string::npos ? std::string::npos
                                                       : comma - begin);
    if (!token.empty()) {
      result.push_back(static_cast<uint32_t>(ParseUint64(token.c_str(),
                                                         "depth")));
    }
    if (comma == std::string::npos) {
      break;
    }
    begin = comma + 1;
  }
  if (result.empty()) {
    result.push_back(1);
  }
  return result;
}

void Usage(const char* argv0) {
  std::cout
      << "usage: " << argv0 << " [options]\n"
      << "  --subtest t6a|t6b|t6c|t6d|t6e|t6f|all\n"
      << "  --db_path path\n"
      << "  --threads n\n"
      << "  --wal_buffer_size n\n"
      << "  --whoami n\n"
      << "  --memtable_target_size_bytes n\n"
      << "  --records_per_epoch n\n"
      << "  --value_size n\n"
      << "  --epoch_count n\n"
      << "  --compaction_prepare_epochs n\n"
      << "  --metadata_commit_count n\n"
      << "  --duration_seconds n\n"
      << "  --timeout_seconds n\n"
      << "  --depths 1,2,4\n"
      << "  --force_fresh 0|1\n";
}

ProgramOptions ParseOptions(int argc, char** argv) {
  ProgramOptions options;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto need_value = [&](const char* name) -> const char* {
      if (i + 1 >= argc) {
        std::cerr << "missing value for " << name << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (arg == "--help" || arg == "-h") {
      Usage(argv[0]);
      std::exit(0);
    } else if (arg == "--subtest") {
      options.subtest = need_value(arg.c_str());
    } else if (arg == "--db_path") {
      options.db_path = need_value(arg.c_str());
    } else if (arg == "--threads") {
      options.thread_num = ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--wal_buffer_size") {
      options.wal_buffer_size =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--whoami") {
      options.whoami = ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--memtable_target_size_bytes") {
      options.memtable_target_size_bytes =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--records_per_epoch") {
      options.records_per_epoch =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--value_size") {
      options.value_size = ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--epoch_count") {
      options.epoch_count = ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--compaction_prepare_epochs") {
      options.compaction_prepare_epochs =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--metadata_commit_count") {
      options.metadata_commit_count =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--duration_seconds") {
      options.duration_seconds =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--timeout_seconds") {
      options.timeout_seconds =
          ParseUint64(need_value(arg.c_str()), arg.c_str());
    } else if (arg == "--depths") {
      options.depths = ParseDepths(need_value(arg.c_str()));
    } else if (arg == "--force_fresh") {
      options.force_fresh = ParseUint64(need_value(arg.c_str()), arg.c_str()) != 0;
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      Usage(argv[0]);
      std::exit(2);
    }
  }
  return options;
}

class NoFDBBackgroundModuleTestHarness {
 public:
  explicit NoFDBBackgroundModuleTestHarness(ProgramOptions options)
      : options_(std::move(options)) {}

  ~NoFDBBackgroundModuleTestHarness() { Close(); }

  Status Open() {
    std::filesystem::create_directories(options_.db_path);
    DBOptions db_options;
    db_options.create_if_missing = true;
    db_options.use_nofdb_impl = true;
    db_options.nofdb_thread_num = options_.thread_num;
    db_options.wal_buffer_size = options_.wal_buffer_size;
    db_options.whoami = static_cast<uint8_t>(options_.whoami);
    db_options.whoami_of_current_process = options_.whoami;
    db_options.is_degraded_service = false;
    db_options.nofdb_force_fresh = options_.force_fresh;

    ColumnFamilyOptions cf_options;
    cf_options.write_buffer_size = options_.memtable_target_size_bytes;
    ROCKSDB_NAMESPACE::Options rocks_options(db_options, cf_options);
    DB* opened = nullptr;
    Status s = DB::Open(rocks_options, options_.db_path, &opened);
    if (!s.ok()) {
      return s;
    }
    db_.reset(static_cast<NoFDBImpl*>(opened));
    if (db_ == nullptr || db_->background_service_ == nullptr) {
      return Status::InvalidArgument("opened DB is not NoFDBImpl");
    }
    return Status::OK();
  }

  void Close() {
    if (db_ != nullptr) {
      db_.reset();
    }
  }

  Status Run() {
    if (options_.subtest == "all") {
      Status s = RunT6A();
      if (!s.ok()) return s;
      s = RunT6B();
      if (!s.ok()) return s;
      s = RunT6C();
      if (!s.ok()) return s;
      s = RunT6D();
      if (!s.ok()) return s;
      s = RunT6E();
      if (!s.ok()) return s;
      return RunT6F();
    }
    if (options_.subtest == "t6a") return RunT6A();
    if (options_.subtest == "t6b") return RunT6B();
    if (options_.subtest == "t6c") return RunT6C();
    if (options_.subtest == "t6d") return RunT6D();
    if (options_.subtest == "t6e") return RunT6E();
    if (options_.subtest == "t6f") return RunT6F();
    return Status::InvalidArgument("unsupported subtest: " + options_.subtest);
  }

 private:
  NoFDBForegroundOwnerState* Owner(uint32_t owner_id) {
    if (db_ == nullptr || owner_id >= db_->foreground_owners_.size()) {
      return nullptr;
    }
    return db_->foreground_owners_[owner_id].get();
  }

  NoFDBBackgroundRuntimeStats RuntimeStats() const {
    return db_->background_service_->SnapshotRuntimeStats();
  }

  Status CheckFatal() const {
    if (db_ == nullptr || db_->background_service_ == nullptr) {
      return Status::InvalidArgument("background service unavailable");
    }
    return db_->background_service_->fatal_error();
  }

  Status PushSealedEpoch(uint32_t owner_id, uint64_t epoch_id,
                         uint64_t records_per_epoch, uint64_t value_size,
                         uint64_t* logical_bytes) {
    NoFDBForegroundOwnerState* owner = Owner(owner_id);
    if (owner == nullptr) {
      return Status::InvalidArgument("invalid owner id");
    }
    NoFDBMemtable* memtable = new NoFDBMemtable(
        db_->options_, db_->internal_comparator_,
        options_.memtable_target_size_bytes);
    memtable->Ref();
    const uint64_t first_sequence =
        db_->versions_->AllocateSequenceBlock(records_per_epoch);
    std::string value(value_size, static_cast<char>('a' + (epoch_id % 23)));
    WriteOptions write_options;
    uint64_t bytes = 0;
    for (uint64_t i = 0; i < records_per_epoch; ++i) {
      std::ostringstream key;
      key << "t6:" << std::setw(4) << std::setfill('0') << owner_id << ":"
          << std::setw(12) << epoch_id << ":" << std::setw(12) << i;
      const std::string key_str = key.str();
      Status s = memtable->Put(write_options, Slice(key_str), Slice(value),
                               first_sequence + i);
      if (!s.ok()) {
        memtable->Unref();
        return s;
      }
      bytes += key_str.size() + value.size();
    }

    NoFDBSealedMemtableEpoch sealed;
    sealed.owner_id = owner_id;
    sealed.storage_stripe = owner->storage_stripe;
    sealed.mem_epoch_id = epoch_id;
    sealed.memtable = memtable;
    sealed.epoch_state.reset(new NoFDBForegroundEpoch(memtable, epoch_id));
    sealed.epoch_state->StopAccepting();
    Status s = owner->sealed_epochs.ProducerPush(std::move(sealed));
    if (!s.ok()) {
      return s;
    }
    if (logical_bytes != nullptr) {
      *logical_bytes += bytes;
    }
    return Status::OK();
  }

  Status ProduceEpochsWithDepth(uint32_t owner_id, uint32_t depth,
                                uint64_t epoch_count,
                                uint64_t* produced_epochs,
                                uint64_t* logical_bytes,
                                uint64_t* producer_blocked_cycles) {
    NoFDBForegroundOwnerState* owner = Owner(owner_id);
    if (owner == nullptr) {
      return Status::InvalidArgument("invalid owner id");
    }
    const uint64_t first_epoch = next_epoch_id_;
    while (*produced_epochs < epoch_count) {
      Status fatal = CheckFatal();
      if (!fatal.ok()) {
        return fatal;
      }
      if (owner->sealed_epochs.size() < depth) {
        Status s = PushSealedEpoch(owner_id, first_epoch + *produced_epochs,
                                   options_.records_per_epoch,
                                   options_.value_size, logical_bytes);
        if (!s.ok()) {
          if (s.IsBusy()) {
            ++(*producer_blocked_cycles);
            port::AsmVolatilePause();
            continue;
          }
          return s;
        }
        ++(*produced_epochs);
      } else {
        ++(*producer_blocked_cycles);
        port::AsmVolatilePause();
      }
    }
    next_epoch_id_ += epoch_count;
    return Status::OK();
  }

  Status WaitForTaskCompletion(NoFDBBackgroundTaskKind kind, uint64_t target,
                               const NoFDBBackgroundRuntimeStats& before) {
    const uint64_t start = NowMicros();
    const size_t index = TaskIndex(kind);
    while (true) {
      Status fatal = CheckFatal();
      if (!fatal.ok()) {
        return fatal;
      }
      const NoFDBBackgroundRuntimeStats now = RuntimeStats();
      const uint64_t completed =
          now.task[index].completed - before.task[index].completed;
      if (completed >= target) {
        return Status::OK();
      }
      if (NowMicros() - start > options_.timeout_seconds * 1000000ULL) {
        std::ostringstream message;
        message << "waiting for background task completion: kind="
                << NoFDBBackgroundTaskKindName(kind)
                << " completed=" << completed << " target=" << target;
        return Status::TimedOut(message.str());
      }
      port::AsmVolatilePause();
    }
  }

  Status WaitForSealedDrain(uint32_t owner_id) {
    NoFDBForegroundOwnerState* owner = Owner(owner_id);
    if (owner == nullptr) {
      return Status::InvalidArgument("invalid owner id");
    }
    const uint64_t start = NowMicros();
    while (!owner->sealed_epochs.empty()) {
      Status fatal = CheckFatal();
      if (!fatal.ok()) {
        return fatal;
      }
      if (NowMicros() - start > options_.timeout_seconds * 1000000ULL) {
        return Status::TimedOut("waiting for sealed epoch drain");
      }
      port::AsmVolatilePause();
    }
    return Status::OK();
  }

  Status RunT6A() {
    const auto startup = db_->background_service_->SnapshotStartupStats();
    const auto runtime = RuntimeStats();
    std::cout << "metric type=startup worker_count=" << startup.worker_count
              << " started_workers=" << startup.started_workers
              << " stopped_workers=" << startup.stopped_workers
              << " affinity_failures=" << startup.affinity_failures
              << " affinity_success=" << (startup.affinity_success ? 1 : 0)
              << "\n";
    std::cout << "metric type=worker idle_loops=" << runtime.worker_idle_loops
              << " task_steps=" << runtime.worker_task_steps << "\n";
    Status s = CheckFatal();
    const bool ok = s.ok() && startup.worker_count == startup.started_workers &&
                    startup.worker_count > 0;
    std::cout << "result subtest=t6a status=" << (ok ? "pass" : "fail")
              << " message=\"" << (ok ? "background service started"
                                      : s.ToString())
              << "\"\n";
    return ok ? Status::OK() : s.ok() ? Status::Corruption("T6A failed") : s;
  }

  Status RunT6B() {
    for (uint32_t depth : options_.depths) {
      NoFIOEngineSnapshotAndResetStats();
      const auto before = RuntimeStats();
      const auto io_before = NoFIOEngineSnapshotStats();
      uint64_t produced = 0;
      uint64_t logical_bytes = 0;
      uint64_t producer_blocked_cycles = 0;
      const uint64_t start = NowMicros();
      Status s = ProduceEpochsWithDepth(0, depth, options_.epoch_count,
                                        &produced, &logical_bytes,
                                        &producer_blocked_cycles);
      if (!s.ok()) {
        return s;
      }
      s = WaitForTaskCompletion(NoFDBBackgroundTaskKind::kFlushEpoch,
                                produced, before);
      if (!s.ok()) {
        return s;
      }
      s = WaitForSealedDrain(0);
      if (!s.ok()) {
        return s;
      }
      const uint64_t elapsed = NowMicros() - start;
      const auto after = RuntimeStats();
      const auto io_after = NoFIOEngineSnapshotStats();
      const RuntimeDelta delta = DeltaRuntime(after, before);
      const NoFIOEngineBreakdownStats io_delta = DeltaIO(io_after, io_before);
      PrintTaskMetrics(delta);
      PrintIOMetrics(io_delta, elapsed);
      const TaskDelta& compaction =
          delta.task[TaskIndex(NoFDBBackgroundTaskKind::kL0Compaction)];
      const auto write_dir = static_cast<size_t>(NoFOpCode::Write);
      const auto compaction_source =
          static_cast<size_t>(NoFIOEngineSource::Compaction);
      const bool isolated =
          compaction.completed == 0 &&
          io_delta.counters[write_dir][compaction_source].completed_bytes == 0;
      std::cout << "result subtest=t6b depth=" << depth
                << " status=" << (isolated ? "pass" : "fail")
                << " produced_epochs=" << produced
                << " logical_bytes=" << logical_bytes
                << " elapsed_us=" << elapsed
                << " producer_blocked_cycles=" << producer_blocked_cycles
                << " message=\"isolated flush"
                << (isolated ? "" : " violated by compaction") << "\"\n";
      if (!isolated) {
        return Status::Corruption("T6B compaction isolation failed");
      }
    }
    return Status::OK();
  }

  Status RunT6C() {
    NoFIOEngineSnapshotAndResetStats();
    const auto before = RuntimeStats();
    const auto io_before = NoFIOEngineSnapshotStats();
    std::vector<std::unique_ptr<NoFDBVersionEdit>> edits;
    edits.reserve(options_.metadata_commit_count);
    const uint64_t start = NowMicros();
    for (uint64_t i = 0; i < options_.metadata_commit_count; ++i) {
      std::unique_ptr<NoFDBVersionEdit> edit(new NoFDBVersionEdit());
      Status s = db_->CaptureOwnerWALStateForMetadata(edit.get());
      if (!s.ok()) {
        return s;
      }
      NoFDBBackgroundTask* task = nullptr;
      s = db_->background_service_->AllocateTask(
          NoFDBBackgroundTaskKind::kMetadataCommit,
          NoFDBBackgroundTaskPriority::kNormal, &task);
      if (!s.ok()) {
        return s;
      }
      task->assigned_worker = 0;
      task->commit.versions = db_->versions_;
      task->commit.edit = edit.get();
      task->commit.version_ref_lock = db_->_lock_imm_and_version_ref;
      task->commit.source_kind = NoFDBBackgroundTaskKind::kMetadataCommit;
      s = db_->background_service_->SubmitMetadataCommit(0, task);
      if (!s.ok()) {
        db_->background_service_->CompleteTask(task, s);
        return s;
      }
      edits.push_back(std::move(edit));
      s = WaitForTaskCompletion(NoFDBBackgroundTaskKind::kMetadataCommit,
                                i + 1, before);
      if (!s.ok()) {
        return s;
      }
    }
    const uint64_t elapsed = NowMicros() - start;
    const RuntimeDelta delta = DeltaRuntime(RuntimeStats(), before);
    const NoFIOEngineBreakdownStats io_delta =
        DeltaIO(NoFIOEngineSnapshotStats(), io_before);
    PrintTaskMetrics(delta);
    PrintIOMetrics(io_delta, elapsed);
    std::cout << "result subtest=t6c status=pass commits="
              << options_.metadata_commit_count << " elapsed_us=" << elapsed
              << "\n";
    return Status::OK();
  }

  Status RunT6D() {
    NoFIOEngineSnapshotAndResetStats();
    const auto before = RuntimeStats();
    const auto io_before = NoFIOEngineSnapshotStats();
    NoFDBWALReclaimTask reclaim;
    reclaim.Init(0, db_->background_service_.get());
    const uint64_t start = NowMicros();
    Status s = reclaim.Start(db_.get(), Owner(0), next_epoch_id_++);
    if (!s.ok()) {
      return s;
    }
    while (!reclaim.done()) {
      reclaim.Advance(nullptr);
      if (!reclaim.status().ok()) {
        return reclaim.status();
      }
      if (NowMicros() - start > options_.timeout_seconds * 1000000ULL) {
        return Status::TimedOut("waiting for WAL reclaim");
      }
      port::AsmVolatilePause();
    }
    reclaim.Reset();
    const uint64_t elapsed = NowMicros() - start;
    const RuntimeDelta delta = DeltaRuntime(RuntimeStats(), before);
    const NoFIOEngineBreakdownStats io_delta =
        DeltaIO(NoFIOEngineSnapshotStats(), io_before);
    PrintTaskMetrics(delta);
    PrintIOMetrics(io_delta, elapsed);
    std::cout << "result subtest=t6d status=pass elapsed_us=" << elapsed
              << " message=\"WAL reclaim state machine completed; reset bytes "
                 "may be zero when no candidate is reclaimable\"\n";
    return Status::OK();
  }

  Status RunT6E() {
    uint64_t produced = 0;
    uint64_t logical_bytes = 0;
    uint64_t blocked = 0;
    NoFDBBackgroundRuntimeStats prepare_before = RuntimeStats();
    Status s = ProduceEpochsWithDepth(0, 4, options_.compaction_prepare_epochs,
                                      &produced, &logical_bytes, &blocked);
    if (!s.ok()) {
      return s;
    }
    s = WaitForTaskCompletion(NoFDBBackgroundTaskKind::kFlushEpoch, produced,
                              prepare_before);
    if (!s.ok()) {
      return s;
    }
    s = WaitForSealedDrain(0);
    if (!s.ok()) {
      return s;
    }

    NoFIOEngineSnapshotAndResetStats();
    const auto before = RuntimeStats();
    const auto io_before = NoFIOEngineSnapshotStats();
    const uint64_t start = NowMicros();
    db_->background_service_->RequestL0Compaction();
    s = WaitForTaskCompletion(NoFDBBackgroundTaskKind::kL0Compaction, 1,
                              before);
    if (!s.ok()) {
      return s;
    }
    const uint64_t elapsed = NowMicros() - start;
    const RuntimeDelta delta = DeltaRuntime(RuntimeStats(), before);
    const NoFIOEngineBreakdownStats io_delta =
        DeltaIO(NoFIOEngineSnapshotStats(), io_before);
    PrintTaskMetrics(delta);
    PrintIOMetrics(io_delta, elapsed);
    std::cout << "result subtest=t6e status=pass prepared_epochs=" << produced
              << " logical_bytes=" << logical_bytes
              << " elapsed_us=" << elapsed << "\n";
    return Status::OK();
  }

  Status RunT6F() {
    for (uint32_t depth : options_.depths) {
      NoFIOEngineSnapshotAndResetStats();
      const auto before = RuntimeStats();
      const auto io_before = NoFIOEngineSnapshotStats();
      const uint64_t start = NowMicros();
      uint64_t produced = 0;
      uint64_t logical_bytes = 0;
      uint64_t blocked = 0;
      NoFDBForegroundOwnerState* owner = Owner(0);
      if (owner == nullptr) {
        return Status::InvalidArgument("invalid owner id");
      }
      while (NowMicros() - start < options_.duration_seconds * 1000000ULL) {
        Status fatal = CheckFatal();
        if (!fatal.ok()) {
          return fatal;
        }
        if (owner->sealed_epochs.size() < depth) {
          Status s = PushSealedEpoch(0, next_epoch_id_++,
                                     options_.records_per_epoch,
                                     options_.value_size, &logical_bytes);
          if (s.ok()) {
            ++produced;
          } else if (s.IsBusy()) {
            ++blocked;
            port::AsmVolatilePause();
          } else {
            return s;
          }
        } else {
          ++blocked;
          port::AsmVolatilePause();
        }
      }
      const auto after_produce = RuntimeStats();
      const uint64_t flush_completed =
          after_produce.task[TaskIndex(NoFDBBackgroundTaskKind::kFlushEpoch)]
              .completed -
          before.task[TaskIndex(NoFDBBackgroundTaskKind::kFlushEpoch)]
              .completed;
      std::cout << "progress subtest=t6f depth=" << depth
                << " produced_epochs=" << produced
                << " flush_completed=" << flush_completed
                << " producer_blocked_cycles=" << blocked << "\n"
                << std::flush;
      Status s = WaitForTaskCompletion(NoFDBBackgroundTaskKind::kFlushEpoch,
                                       produced, before);
      if (!s.ok()) {
        return s;
      }
      s = WaitForSealedDrain(0);
      if (!s.ok()) {
        return s;
      }
      const uint64_t elapsed = NowMicros() - start;
      const RuntimeDelta delta = DeltaRuntime(RuntimeStats(), before);
      const NoFIOEngineBreakdownStats io_delta =
          DeltaIO(NoFIOEngineSnapshotStats(), io_before);
      PrintTaskMetrics(delta);
      PrintIOMetrics(io_delta, elapsed);
      const uint64_t total_io_bytes = TotalCompletedBytes(io_delta);
      const double total_mib_s =
          elapsed == 0 ? 0.0
                       : (static_cast<double>(total_io_bytes) /
                          (1024.0 * 1024.0)) /
                             (static_cast<double>(elapsed) / 1000000.0);
      std::cout << "result subtest=t6f depth=" << depth
                << " status=pass produced_epochs=" << produced
                << " logical_bytes=" << logical_bytes
                << " total_io_bytes=" << total_io_bytes << " total_mib_s="
                << std::fixed << std::setprecision(3) << total_mib_s
                << " elapsed_us=" << elapsed
                << " producer_blocked_cycles=" << blocked << "\n";
    }
    return Status::OK();
  }

  ProgramOptions options_;
  std::unique_ptr<NoFDBImpl> db_;
  uint64_t next_epoch_id_ = 1000;
};

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::ProgramOptions options =
      ROCKSDB_NAMESPACE::ParseOptions(argc, argv);
  ROCKSDB_NAMESPACE::NoFDBBackgroundModuleTestHarness harness(options);
  ROCKSDB_NAMESPACE::Status s = harness.Open();
  if (!s.ok()) {
    std::cerr << "open failed: " << s.ToString() << "\n";
    return 1;
  }
  s = harness.Run();
  if (!s.ok()) {
    std::cerr << "run failed: " << s.ToString() << "\n";
    std::cout << "result subtest=" << options.subtest << " status=fail"
              << " message=\"" << s.ToString() << "\"\n";
    return 1;
  }
  return 0;
}
