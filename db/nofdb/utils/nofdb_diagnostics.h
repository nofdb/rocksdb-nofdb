#ifndef NOFDB_DIAGNOSTICS_H
#define NOFDB_DIAGNOSTICS_H

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

// NOT thread-safe
struct TimingCounter {
  uint64_t num_;
  uint64_t sum_;
  uint64_t sum_squared_;
  uint64_t min_;
  uint64_t max_;

#ifdef NOFDB_ENABLE_DIAGNOSTICS
  TimingCounter();
  ~TimingCounter();

  TimingCounter operator + (TimingCounter const &tc);
  void operator += (TimingCounter const &tc);
  void AddTiming(uint64_t time);

  uint64_t GetNum() const;
  double GetSum() const;
  double GetMin() const;
  double GetMax() const;
  double GetAvg() const;
  double GetStandardDeviation() const; 
#else
  TimingCounter()
      : num_(0), sum_(0), sum_squared_(0), min_(0), max_(0) {}
  ~TimingCounter() = default;

  TimingCounter operator + (TimingCounter const &tc) {
    (void)tc;
    return TimingCounter();
  }
  void operator += (TimingCounter const &tc) { (void)tc; }
  void AddTiming(uint64_t time) { (void)time; }

  uint64_t GetNum() const { return 0; }
  double GetSum() const { return 0.; }
  double GetMin() const { return -1.; }
  double GetMax() const { return -1.; }
  double GetAvg() const { return -1.; }
  double GetStandardDeviation() const { return -1.; }
#endif
};

// NOT thread-safe
struct NoFDBDiagnostics {
  std::string name_;
  uint64_t bytes_written_;
  uint64_t append_operations_counter_;
  uint64_t bytes_read_;
  uint64_t read_operations_counter_;
  uint64_t zones_erased_counter_;
  std::vector<uint64_t> zones_erased_;
  std::vector<uint64_t> append_operations_;
};

struct NoFDBRequestTraceContext {
  uint64_t request_id = 0;
  uint64_t thread_id = 0;
  bool active = false;
  bool sampled = false;
  std::chrono::steady_clock::time_point start_time;
};

#ifdef NOFDB_ENABLE_DIAGNOSTICS
void NoFDBDiagnosticsReset();
void NoFDBDiagnosticsSetEnabled(bool enabled);
bool NoFDBDiagnosticsEnabled();
void NoFDBDiagnosticsSetStageHistogramEnabled(bool enabled);
bool NoFDBDiagnosticsStageHistogramEnabled();
void NoFDBDiagnosticsSetRequestTraceEnabled(bool enabled);
bool NoFDBDiagnosticsRequestTraceEnabled();
void NoFDBDiagnosticsSetRequestTraceSampling(uint64_t sample_rate,
                                             uint64_t max_events);
uint64_t NoFDBDiagnosticsNextRequestId(uint64_t thread_id);
void NoFDBDiagnosticsSetRequestContext(uint64_t request_id, uint64_t thread_id);
void NoFDBDiagnosticsClearRequestContext();
NoFDBRequestTraceContext NoFDBDiagnosticsCurrentRequestContext();
void NoFDBDiagnosticsRecordStage(const std::string& name, uint64_t value_us);
void NoFDBDiagnosticsRecordStageForRequest(
    const std::string& name, uint64_t value_us,
    const NoFDBRequestTraceContext& context,
    const std::string& source = "nofdb", int64_t node_id = -1);
void NoFDBDiagnosticsRecordTraceEvent(
    const std::string& source, const std::string& name, uint64_t value_us,
    int64_t node_id = -1);
void NoFDBDiagnosticsRecordCounter(const std::string& name, uint64_t delta = 1);
std::string NoFDBDiagnosticsBuildJson();
std::string NoFDBDiagnosticsBuildCsv();
std::string NoFDBDiagnosticsBuildRequestTraceCsv();
#else
inline void NoFDBDiagnosticsReset() {}
inline void NoFDBDiagnosticsSetEnabled(bool enabled) { (void)enabled; }
inline bool NoFDBDiagnosticsEnabled() { return false; }
inline void NoFDBDiagnosticsSetStageHistogramEnabled(bool enabled) {
  (void)enabled;
}
inline bool NoFDBDiagnosticsStageHistogramEnabled() { return false; }
inline void NoFDBDiagnosticsSetRequestTraceEnabled(bool enabled) {
  (void)enabled;
}
inline bool NoFDBDiagnosticsRequestTraceEnabled() { return false; }
inline void NoFDBDiagnosticsSetRequestTraceSampling(uint64_t sample_rate,
                                                    uint64_t max_events) {
  (void)sample_rate;
  (void)max_events;
}
inline uint64_t NoFDBDiagnosticsNextRequestId(uint64_t thread_id) {
  (void)thread_id;
  return 0;
}
inline void NoFDBDiagnosticsSetRequestContext(uint64_t request_id,
                                              uint64_t thread_id) {
  (void)request_id;
  (void)thread_id;
}
inline void NoFDBDiagnosticsClearRequestContext() {}
inline NoFDBRequestTraceContext NoFDBDiagnosticsCurrentRequestContext() {
  return NoFDBRequestTraceContext();
}
inline void NoFDBDiagnosticsRecordStage(const std::string& name,
                                        uint64_t value_us) {
  (void)name;
  (void)value_us;
}
inline void NoFDBDiagnosticsRecordStageForRequest(
    const std::string& name, uint64_t value_us,
    const NoFDBRequestTraceContext& context,
    const std::string& source = "nofdb", int64_t node_id = -1) {
  (void)name;
  (void)value_us;
  (void)context;
  (void)source;
  (void)node_id;
}
inline void NoFDBDiagnosticsRecordTraceEvent(
    const std::string& source, const std::string& name, uint64_t value_us,
    int64_t node_id = -1) {
  (void)source;
  (void)name;
  (void)value_us;
  (void)node_id;
}
inline void NoFDBDiagnosticsRecordCounter(const std::string& name,
                                          uint64_t delta = 1) {
  (void)name;
  (void)delta;
}
inline std::string NoFDBDiagnosticsBuildJson() { return std::string(); }
inline std::string NoFDBDiagnosticsBuildCsv() { return std::string(); }
inline std::string NoFDBDiagnosticsBuildRequestTraceCsv() {
  return std::string();
}
#endif
}  // namespace ROCKSDB_NAMESPACE

#ifdef NOFDB_ENABLE_DIAGNOSTICS
#define NOFDB_DIAG_ONLY(code) \
  do {                        \
    code                      \
  } while (false)
#define NOFDB_DIAG_TIME_START(clock) ((clock)->NowMicros())
#define NOFDB_DIAG_TIME_ELAPSED(clock, start) ((clock)->NowMicros() - (start))
#define NOFDB_DIAG_ADD_TIMING(counter, value) (counter).AddTiming(value)
#define NOFDB_DIAG_ADD_TIMING_SINCE(counter, clock, start) \
  (counter).AddTiming((clock)->NowMicros() - (start))
#else
#define NOFDB_DIAG_ONLY(code) \
  do {                        \
  } while (false)
#define NOFDB_DIAG_TIME_START(clock) 0
#define NOFDB_DIAG_TIME_ELAPSED(clock, start) 0
#define NOFDB_DIAG_ADD_TIMING(counter, value) \
  do {                                        \
    (void)(value);                            \
  } while (false)
#define NOFDB_DIAG_ADD_TIMING_SINCE(counter, clock, start) \
  do {                                                     \
    (void)(start);                                         \
  } while (false)
#endif

#endif // NOFDB_DIAGNOSTICS_H
