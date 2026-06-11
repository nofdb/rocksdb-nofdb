#include "db/nofdb/utils/nofdb_diagnostics.h"

#ifdef NOFDB_ENABLE_DIAGNOSTICS

#include <algorithm>
#include <atomic>
#include <cmath>
#include <iomanip>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <sstream>
#include <utility>

namespace ROCKSDB_NAMESPACE {
namespace {

std::atomic<bool> g_diag_enabled{false};
std::atomic<bool> g_stage_hist_enabled{false};
std::atomic<bool> g_request_trace_enabled{false};
std::atomic<uint64_t> g_request_trace_sample_rate{1};
std::atomic<uint64_t> g_request_trace_max_events{0};
std::atomic<uint64_t> g_next_request_id{1};
std::atomic<uint64_t> g_next_trace_seq{1};
thread_local NoFDBRequestTraceContext g_request_context;
std::mutex g_diag_mu;
std::map<std::string, std::vector<uint64_t>> g_diag_samples;
std::map<std::string, uint64_t> g_diag_counters;

struct RequestTraceEvent {
  uint64_t sequence = 0;
  uint64_t request_id = 0;
  uint64_t thread_id = 0;
  std::string source;
  std::string stage;
  uint64_t value_us = 0;
  int64_t node_id = -1;
  uint64_t start_offset_us = 0;
  uint64_t end_offset_us = 0;
};

std::vector<RequestTraceEvent> g_request_trace_events;

struct SampleSummary {
  uint64_t count = 0;
  double avg = -1;
  double stddev = -1;
  uint64_t min = 0;
  uint64_t p50 = 0;
  uint64_t p90 = 0;
  uint64_t p99 = 0;
  uint64_t p999 = 0;
  uint64_t max = 0;
};

std::string JsonEscape(const std::string& in) {
  std::ostringstream out;
  for (char c : in) {
    switch (c) {
      case '\\':
        out << "\\\\";
        break;
      case '"':
        out << "\\\"";
        break;
      case '\n':
        out << "\\n";
        break;
      case '\r':
        out << "\\r";
        break;
      case '\t':
        out << "\\t";
        break;
      default:
        out << c;
        break;
    }
  }
  return out.str();
}

std::string CsvEscape(const std::string& in) {
  bool needs_quote = false;
  for (char c : in) {
    if (c == ',' || c == '"' || c == '\n' || c == '\r') {
      needs_quote = true;
      break;
    }
  }
  if (!needs_quote) {
    return in;
  }
  std::ostringstream out;
  out << '"';
  for (char c : in) {
    if (c == '"') {
      out << "\"\"";
    } else {
      out << c;
    }
  }
  out << '"';
  return out.str();
}

uint64_t PercentileFromSorted(const std::vector<uint64_t>& values,
                              double percentile) {
  if (values.empty()) {
    return 0;
  }
  double rank = (percentile / 100.0) * static_cast<double>(values.size() - 1);
  return values[static_cast<size_t>(std::round(rank))];
}

SampleSummary Summarize(std::vector<uint64_t> values) {
  SampleSummary summary;
  summary.count = values.size();
  if (values.empty()) {
    return summary;
  }
  std::sort(values.begin(), values.end());
  uint64_t sum = 0;
  long double sum_squared = 0;
  for (uint64_t value : values) {
    sum += value;
    sum_squared += static_cast<long double>(value) * value;
  }
  summary.avg = static_cast<double>(sum) / static_cast<double>(values.size());
  const long double avg = summary.avg;
  const long double variance =
      sum_squared / static_cast<long double>(values.size()) - avg * avg;
  summary.stddev = static_cast<double>(
      std::sqrt(std::max<long double>(0, variance)));
  summary.min = values.front();
  summary.p50 = PercentileFromSorted(values, 50.0);
  summary.p90 = PercentileFromSorted(values, 90.0);
  summary.p99 = PercentileFromSorted(values, 99.0);
  summary.p999 = PercentileFromSorted(values, 99.9);
  summary.max = values.back();
  return summary;
}

void AppendTraceEventLocked(const NoFDBRequestTraceContext& context,
                            const std::string& source,
                            const std::string& stage, uint64_t value_us,
                            int64_t node_id) {
  if (!g_request_trace_enabled.load(std::memory_order_relaxed) ||
      !context.active || !context.sampled || context.request_id == 0) {
    return;
  }
  uint64_t max_events = g_request_trace_max_events.load(std::memory_order_relaxed);
  if (max_events > 0 && g_request_trace_events.size() >= max_events) {
    return;
  }
  auto end_offset = std::chrono::steady_clock::now() - context.start_time;
  uint64_t end_offset_us = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(end_offset).count());
  uint64_t start_offset_us =
      end_offset_us > value_us ? end_offset_us - value_us : 0;

  RequestTraceEvent event;
  event.sequence = g_next_trace_seq.fetch_add(1, std::memory_order_relaxed);
  event.request_id = context.request_id;
  event.thread_id = context.thread_id;
  event.source = source;
  event.stage = stage;
  event.value_us = value_us;
  event.node_id = node_id;
  event.start_offset_us = start_offset_us;
  event.end_offset_us = end_offset_us;
  g_request_trace_events.emplace_back(std::move(event));
}

void RecordStageLocked(const std::string& name, uint64_t value_us,
                       const NoFDBRequestTraceContext* context,
                       const std::string& source, int64_t node_id) {
  if (g_stage_hist_enabled.load(std::memory_order_relaxed)) {
    g_diag_samples[name].push_back(value_us);
  }
  if (context != nullptr) {
    AppendTraceEventLocked(*context, source, name, value_us, node_id);
  }
}

}  // namespace

TimingCounter::TimingCounter()
    : num_(0),
      sum_(0),
      sum_squared_(0),
      min_(std::numeric_limits<uint64_t>::max()),
      max_(0) {}

TimingCounter::~TimingCounter() {}

TimingCounter TimingCounter::operator+(TimingCounter const &tc) {
  TimingCounter tc_new;
  tc_new.num_ = num_ + tc.num_;
  tc_new.sum_ = sum_ + tc.sum_;
  tc_new.sum_squared_ = sum_squared_ + tc.sum_squared_;
  if (num_ == 0) {
    tc_new.min_ = tc.min_;
    tc_new.max_ = tc.max_;
  } else if (tc.num_ == 0) {
    tc_new.min_ = min_;
    tc_new.max_ = max_;
  } else {
    tc_new.min_ = std::min(min_, tc.min_);
    tc_new.max_ = std::max(max_, tc.max_);
  }
  return tc_new;
}

void TimingCounter::operator+=(TimingCounter const &tc) {
  num_ += tc.num_;
  sum_ += tc.sum_;
  sum_squared_ += tc.sum_squared_;
  if (num_ == 0) {
    min_ = tc.min_;
    max_ = tc.max_;
  } else if (tc.num_ == 0) {
    // nothing to do
  } else {
    min_ = std::min(min_, tc.min_);
    max_ = std::max(max_, tc.max_);
  }
}

void TimingCounter::AddTiming(uint64_t time) {
  if (time > max_) {
    max_ = time;
  }
  if (time < min_) {
    min_ = time;
  }
  num_++;
  sum_ += time;
  sum_squared_ += time * time;
}

uint64_t TimingCounter::GetNum() const { return num_; }

double TimingCounter::GetSum() const { return static_cast<double>(sum_); }

double TimingCounter::GetMin() const {
  return min_ == std::numeric_limits<uint64_t>::max()
             ? -1.
             : static_cast<double>(min_);
}

double TimingCounter::GetMax() const {
  return max_ == 0 ? -1. : static_cast<double>(max_);
}

double TimingCounter::GetAvg() const {
  return num_ == 0 ? -1.
                   : static_cast<double>(sum_) / static_cast<double>(num_);
}

double TimingCounter::GetStandardDeviation() const {
  // See util/histogram.cc from LevelDB. However, we use -1 for none, not 0.
  return num_ == 0 ? -1.
                   : std::sqrt(static_cast<double>(sum_squared_ * num_ -
                                                   sum_ * sum_) /
                               static_cast<double>(num_ * num_));
}

void NoFDBDiagnosticsReset() {
  std::lock_guard<std::mutex> lk(g_diag_mu);
  g_diag_samples.clear();
  g_diag_counters.clear();
  g_request_trace_events.clear();
  g_next_request_id.store(1, std::memory_order_relaxed);
  g_next_trace_seq.store(1, std::memory_order_relaxed);
}

void NoFDBDiagnosticsSetEnabled(bool enabled) {
  g_diag_enabled.store(enabled, std::memory_order_relaxed);
}

bool NoFDBDiagnosticsEnabled() {
  return g_diag_enabled.load(std::memory_order_relaxed);
}

void NoFDBDiagnosticsSetStageHistogramEnabled(bool enabled) {
  g_stage_hist_enabled.store(enabled, std::memory_order_relaxed);
}

bool NoFDBDiagnosticsStageHistogramEnabled() {
  return g_stage_hist_enabled.load(std::memory_order_relaxed);
}

void NoFDBDiagnosticsSetRequestTraceEnabled(bool enabled) {
  g_request_trace_enabled.store(enabled, std::memory_order_relaxed);
}

bool NoFDBDiagnosticsRequestTraceEnabled() {
  return g_request_trace_enabled.load(std::memory_order_relaxed);
}

void NoFDBDiagnosticsSetRequestTraceSampling(uint64_t sample_rate,
                                             uint64_t max_events) {
  g_request_trace_sample_rate.store(sample_rate == 0 ? 1 : sample_rate,
                                    std::memory_order_relaxed);
  g_request_trace_max_events.store(max_events, std::memory_order_relaxed);
}

uint64_t NoFDBDiagnosticsNextRequestId(uint64_t thread_id) {
  uint64_t global_id = g_next_request_id.fetch_add(1, std::memory_order_relaxed);
  return (thread_id << 48) | (global_id & 0x0000FFFFFFFFFFFFULL);
}

void NoFDBDiagnosticsSetRequestContext(uint64_t request_id, uint64_t thread_id) {
  uint64_t sample_rate =
      g_request_trace_sample_rate.load(std::memory_order_relaxed);
  uint64_t low_id = request_id & 0x0000FFFFFFFFFFFFULL;
  g_request_context.request_id = request_id;
  g_request_context.thread_id = thread_id;
  g_request_context.active = request_id != 0;
  g_request_context.sampled =
      NoFDBDiagnosticsRequestTraceEnabled() && request_id != 0 &&
      (sample_rate <= 1 || (low_id % sample_rate) == 0);
  g_request_context.start_time = std::chrono::steady_clock::now();
}

void NoFDBDiagnosticsClearRequestContext() {
  g_request_context = NoFDBRequestTraceContext();
}

NoFDBRequestTraceContext NoFDBDiagnosticsCurrentRequestContext() {
  return g_request_context;
}

void NoFDBDiagnosticsRecordStage(const std::string& name, uint64_t value_us) {
  if (!NoFDBDiagnosticsEnabled()) {
    return;
  }
  NoFDBRequestTraceContext context = NoFDBDiagnosticsCurrentRequestContext();
  if (!NoFDBDiagnosticsStageHistogramEnabled() &&
      (!context.active || !context.sampled)) {
    return;
  }
  std::lock_guard<std::mutex> lk(g_diag_mu);
  RecordStageLocked(name, value_us, context.active ? &context : nullptr,
                    "nofdb", -1);
}

void NoFDBDiagnosticsRecordStageForRequest(
    const std::string& name, uint64_t value_us,
    const NoFDBRequestTraceContext& context, const std::string& source,
    int64_t node_id) {
  if (!NoFDBDiagnosticsEnabled()) {
    return;
  }
  if (!NoFDBDiagnosticsStageHistogramEnabled() &&
      (!context.active || !context.sampled)) {
    return;
  }
  std::lock_guard<std::mutex> lk(g_diag_mu);
  RecordStageLocked(name, value_us, context.active ? &context : nullptr,
                    source, node_id);
}

void NoFDBDiagnosticsRecordTraceEvent(const std::string& source,
                                      const std::string& name,
                                      uint64_t value_us, int64_t node_id) {
  if (!NoFDBDiagnosticsEnabled()) {
    return;
  }
  if (!NoFDBDiagnosticsRequestTraceEnabled()) {
    return;
  }
  NoFDBRequestTraceContext context = NoFDBDiagnosticsCurrentRequestContext();
  if (!context.active || !context.sampled) {
    return;
  }
  std::lock_guard<std::mutex> lk(g_diag_mu);
  AppendTraceEventLocked(context, source, name, value_us, node_id);
}

void NoFDBDiagnosticsRecordCounter(const std::string& name, uint64_t delta) {
  if (!NoFDBDiagnosticsEnabled()) {
    return;
  }
  std::lock_guard<std::mutex> lk(g_diag_mu);
  g_diag_counters[name] += delta;
}

std::string NoFDBDiagnosticsBuildJson() {
  std::map<std::string, std::vector<uint64_t>> samples;
  std::map<std::string, uint64_t> counters;
  {
    std::lock_guard<std::mutex> lk(g_diag_mu);
    samples = g_diag_samples;
    counters = g_diag_counters;
  }

  std::ostringstream out;
  out << std::fixed << std::setprecision(3);
  out << "{\n";
  out << "  \"enabled\": " << (NoFDBDiagnosticsEnabled() ? "true" : "false") << ",\n";
  out << "  \"stage_histogram_enabled\": "
      << (NoFDBDiagnosticsStageHistogramEnabled() ? "true" : "false") << ",\n";
  out << "  \"request_trace_enabled\": "
      << (NoFDBDiagnosticsRequestTraceEnabled() ? "true" : "false") << ",\n";
  out << "  \"request_trace_sample_rate\": "
      << g_request_trace_sample_rate.load(std::memory_order_relaxed) << ",\n";
  out << "  \"request_trace_max_events\": "
      << g_request_trace_max_events.load(std::memory_order_relaxed) << ",\n";
  out << "  \"histograms\": {\n";
  for (auto it = samples.begin(); it != samples.end(); ++it) {
    SampleSummary s = Summarize(it->second);
    out << "    \"" << JsonEscape(it->first) << "\": {"
        << "\"count\": " << s.count
        << ", \"avg_us\": " << s.avg
        << ", \"stddev_us\": " << s.stddev
        << ", \"min_us\": " << s.min
        << ", \"p50_us\": " << s.p50
        << ", \"p90_us\": " << s.p90
        << ", \"p99_us\": " << s.p99
        << ", \"p999_us\": " << s.p999
        << ", \"max_us\": " << s.max << "}";
    if (std::next(it) != samples.end()) {
      out << ",";
    }
    out << "\n";
  }
  out << "  },\n";
  out << "  \"counters\": {\n";
  for (auto it = counters.begin(); it != counters.end(); ++it) {
    out << "    \"" << JsonEscape(it->first) << "\": " << it->second;
    if (std::next(it) != counters.end()) {
      out << ",";
    }
    out << "\n";
  }
  out << "  }\n";
  out << "}";
  return out.str();
}

std::string NoFDBDiagnosticsBuildCsv() {
  std::map<std::string, std::vector<uint64_t>> samples;
  std::map<std::string, uint64_t> counters;
  {
    std::lock_guard<std::mutex> lk(g_diag_mu);
    samples = g_diag_samples;
    counters = g_diag_counters;
  }

  std::ostringstream out;
  out << std::fixed << std::setprecision(3);
  for (auto& item : samples) {
    SampleSummary s = Summarize(item.second);
    out << "nofdb," << item.first << ','
        << s.count << ','
        << s.avg << ','
        << s.stddev << ','
        << s.min << ','
        << s.p50 << ','
        << s.p90 << ','
        << s.p99 << ','
        << s.p999 << ','
        << s.max << "\n";
  }
  for (auto& item : counters) {
    out << "nofdb_counter," << item.first << ','
        << item.second << ",,,,,,,,\n";
  }
  return out.str();
}

std::string NoFDBDiagnosticsBuildRequestTraceCsv() {
  std::vector<RequestTraceEvent> events;
  {
    std::lock_guard<std::mutex> lk(g_diag_mu);
    events = g_request_trace_events;
  }

  std::ostringstream out;
  out << "sequence,request_id,thread_id,source,stage,value_us,node_id,start_offset_us,end_offset_us\n";
  for (const auto& event : events) {
    out << event.sequence << ','
        << event.request_id << ','
        << event.thread_id << ','
        << CsvEscape(event.source) << ','
        << CsvEscape(event.stage) << ','
        << event.value_us << ',';
    if (event.node_id >= 0) {
      out << event.node_id;
    }
    out << ','
        << event.start_offset_us << ','
        << event.end_offset_us << "\n";
  }
  return out.str();
}

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_ENABLE_DIAGNOSTICS
