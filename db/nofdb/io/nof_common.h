#ifndef NOF_COMMON_H
#define NOF_COMMON_H

#include <spdk/nvme.h>
#include <spdk/env.h>
#include <spdk/version.h>

#include <iostream>
#include <cstdint>
#include <atomic>
#include <string>
#include <sstream>
#include <list>
#include <vector>
#include <map>
#include <unordered_map>
#include <deque>
#include <thread>
#include <mutex> /* only used in initialization */
#include <future>
#include <functional>
#include <chrono>
#include <cassert>
#include <boost/container/small_vector.hpp>
#include <boost/lockfree/queue.hpp>
#include <boost/lockfree/spsc_queue.hpp>

#define NOF_SUB_NUM 3

typedef uint8_t node_id_t;
typedef boost::container::small_vector<node_id_t, NOF_SUB_NUM> nof_id_vec;

enum class NoFOpCode {
  Write = 0,
  Read,
};

enum class NoFIOEngineSource {
  Unknown = 0,
  WAL,
  Flush,
  Compaction,
  Metadata,
  User,
  Other,
  Count,
};

enum class NoFSubOpRetCode {
  Succeeded = 0,
  QPairFailed,
  QPairStillFailed,
  ConnMiss, 
  ConnStillMiss,
  InternalError,
  NSInvalid,
  UnknownError,
  InitiatorShutdown,
  ConnectFailed,
  ConnectStillFailed,
  Canceled,
  Timeout, 
  IOError,
};

enum class NoFSubOpRetryPolicy {
  AsyncRetry = 0,
  NoRetry,
};

inline std::string to_string(NoFSubOpRetCode code) {
  switch (code) {
    case NoFSubOpRetCode::Succeeded:          return "nof op succeeded";
    case NoFSubOpRetCode::QPairFailed:        return "nof op qpair failed";
    case NoFSubOpRetCode::QPairStillFailed:   return "nof op qpair still failed";
    case NoFSubOpRetCode::ConnMiss:           return "nof op conn miss";
    case NoFSubOpRetCode::ConnStillMiss:      return "nof op conn still miss";
    case NoFSubOpRetCode::InternalError:      return "nof op internal err";
    case NoFSubOpRetCode::NSInvalid:          return "nof op ns invalid";
    case NoFSubOpRetCode::UnknownError:       return "nof op unknown failed";
    case NoFSubOpRetCode::InitiatorShutdown:  return "nof op initiator shutdown";
    case NoFSubOpRetCode::ConnectFailed:      return "nof op connect failed";
    case NoFSubOpRetCode::ConnectStillFailed: return "nof op connect still failed";
    case NoFSubOpRetCode::Canceled:           return "nof op canceled";
    case NoFSubOpRetCode::Timeout:            return "nof op timeout";
    case NoFSubOpRetCode::IOError:            return "nof op EIO";
    default:                               return "unknown return code";
  }
}

enum class NoFOpAck {
  Succeeded = 0,  // IO 成功，返回
  Failed,         // IO 失败，返回
  Canceled,       // peering 流程，IO 取消，不返回
};

enum class NoFInitiatorCMDType {
  Nop = 0,
  Connect,
  Disconnect,
  Shutdown,
};

enum class NoFConnState {
  Connected = 0,
  Connecting,
  Disconnected,
};

#endif // NOF_COMMON_H
