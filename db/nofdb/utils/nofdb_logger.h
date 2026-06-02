#ifndef NOFDB_LOGGER_H
#define NOFDB_LOGGER_H

//#define TROPICAL_DEBUG

#include <rocksdb/rocksdb_namespace.h>

namespace ROCKSDB_NAMESPACE {

enum NoFDBLogLevel : unsigned char {
	NOFDB_DEBUG_LEVEL = 0,
	NOFDB_INFO_LEVEL  = 1,
	NOFDB_PERF_LEVEL  = 2,
	NOFDB_ERROR_LEVEL = 3,
	NOFDB_DISABLED    = 4
};

extern void SetNoFDBLogLevel(const NoFDBLogLevel log_level);
extern NoFDBLogLevel GetNoFDBLogLevel();

#ifdef TROPICAL_DEBUG
#define NOFDB_LOG_INFO(...) \
	NoFDBLog(NoFDBLogLevel::NOFDB_INFO_LEVEL, __FILE__, __LINE__, __func__, __VA_ARGS__)
#else 
#define NOFDB_LOG_INFO(...) do {} while (0)
#endif

#ifdef TROPICAL_DEBUG
#define NOFDB_LOG_PERF(...) \
	NoFDBLog(NoFDBLogLevel::NOFDB_PERF_LEVEL, __FILE__, __LINE__, __func__, __VA_ARGS__)
#else 
#define NOFDB_LOG_PERF(...) do {} while (0)
#endif

#ifdef TROPICAL_DEBUG
#define NOFDB_LOG_ERROR(...) \
	NoFDBLog(NoFDBLogLevel::NOFDB_ERROR_LEVEL, __FILE__, __LINE__, __func__, __VA_ARGS__)
#else 
#define NOFDB_LOG_ERROR(...) do {} while (0)
#endif

#ifdef TROPICAL_DEBUG
#define NOFDB_LOG_DEBUG(...) \
	NoFDBLog(NoFDBLogLevel::NOFDB_DEBUG_LEVEL, __FILE__, __LINE__, __func__, __VA_ARGS__)
#else 
#define NOFDB_LOG_DEBUG(...) do {} while (0)
#endif

extern void NoFDBLog(const NoFDBLogLevel level, const char *file, const int line, const char *func, const char *format, ...) __attribute__((__format__(__printf__, 5, 6)));
}

#endif // NOFDB_LOGGER_H
