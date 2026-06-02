#include "db/nofdb/utils/nofdb_logger.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>

#define MAX_TMPBUF 8192

namespace ROCKSDB_NAMESPACE {

// Globals
NoFDBLogLevel g_nofdb_log_level = NoFDBLogLevel::NOFDB_PERF_LEVEL;

void SetNoFDBLogLevel(const NoFDBLogLevel log_level) {
  g_nofdb_log_level = log_level;
}

NoFDBLogLevel GetNoFDBLogLevel() { return g_nofdb_log_level; }

static void NoFDBVlog(const NoFDBLogLevel level, const char *file, const int line, const char *func, const char *format,
                      va_list ap) {
  if (false) {
    return;
  }
  char buf[MAX_TMPBUF];
  vsnprintf(buf, sizeof(buf), format, ap);
  printf("%s:%4d:%s: %s", file, line, func, buf);
}

void NoFDBLog(const NoFDBLogLevel level, const char *file, const int line, const char *func, const char *format, ...) {
  va_list ap;
  va_start(ap, format);
  NoFDBVlog(level, file, line, func, format, ap);
  va_end(ap);
}

}  // namespace ROCKSDB_NAMESPACE
