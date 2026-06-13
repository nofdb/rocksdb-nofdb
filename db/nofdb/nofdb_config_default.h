#ifndef NOFDB_CONFIG_H
#define NOFDB_CONFIG_H

#include <stddef.h>
#include <stdint.h>
#include <vector>

#include <limits>

#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

#define USE_TLKVCACHE

/* Debug flag or perf related flags can be completely be removed from the binary
   if necesssary. */
// #define TROPICAL_DEBUG
// #define DISABLE_BACKGROUND_OPS // Used for e.g. WALPerfTest
// #define DISABLE_BACKGROUND_OPS_AND_RESETS // Used for e.g. WALPerfTest

// Changing any line here requires rebuilding all DB source files.
// Reasons for statics is static_asserts and as they can be directly used during
// compilation.

namespace NoFDBConfig {
// Versioning options

/** RPC Layer Configs */
constexpr static uint16_t heartbeat_port = 50050;
// unit: seconds
constexpr static uint32_t cpu_monitor_interval = 2;
// unit: ms
constexpr static uint32_t heartbeat_check_interval = 100;

// flush threshold. unit: number of reqs
constexpr static uint64_t flush_threshold = 4000;

constexpr static const char* core_id_str = "3 5 7 9 11 13 15 17 19 21 23 25 27 29 31 33 35 37 39 41 43 45 47 49 51 53 55 57 59 61 63 65 67 69 71";

/** Initiator CPU */
// use cpu core_id = 1
constexpr static int initiator_core_id = 1;
constexpr static uint8_t aux_initiator_num = 0;
constexpr static uint8_t aux_initiator_core_ids[aux_initiator_num]{};

// Kept for compatibility; the initiator foreground path currently busy-polls.
constexpr static bool initiator_polling_sleep = false;

constexpr static const int shm_id = 100; // 用于 spdk 多进程, 这里需要和本地 nvmf_tgt 配置同一个 id
constexpr static int spdk_env_mem_size_mb = 1024;
constexpr static uint32_t nof_nvme_io_queue_size = 1024;
constexpr static uint32_t nof_nvme_io_queue_requests = 1024;

/** brpc RDMA */
constexpr static bool public_use_rdma = false;
constexpr static bool cluster_use_rdma = false;

/** SPDK Configs */
//constexpr static const char* server_addrs = "0,trtype:PCIe traddr:0000:c1:00.0|1,trtype:rdma adrfam:IPv4 traddr:10.10.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:10.10.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
//constexpr static const char* server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:10.10.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:10.10.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
constexpr static const char* server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:192.168.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:192.168.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:192.168.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
constexpr static const char* rpc_server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:192.168.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:192.168.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:192.168.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
/** For server rep */
// constexpr static const char* server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
// constexpr static const char* server_addrs = "1,trtype:rdma adrfam:IPv4 traddr:10.10.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1";
// constexpr static const char* server_addrs = "2,trtype:rdma adrfam:IPv4 traddr:10.10.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";

constexpr static const uint64_t node_num = 3;

/** Amount of zones to reserve for metadata */
constexpr static size_t manifest_blocks = 2048; 

// WAL options
/** Amount of blocks for each WAL */
#ifdef NOFDB_DIRECT_SINGLE_PROCESS
constexpr static size_t blocks_foreach_wal = 1048576U;
#else
constexpr static size_t blocks_foreach_wal = 196608U;
#endif
/** Amount of WALs on one zone region */
#ifdef NOFDB_DIRECT_SINGLE_PROCESS
constexpr static size_t wal_count = 11;
#else
constexpr static size_t wal_count = 3;
#endif
/** Amount of blocks of each concurrency */
constexpr static size_t  wal_manager_count = wal_count;
/** If writes are allowed to be buffered when written to the WAL.
    Increases performance at the cost of persistence. */
#ifdef NOFDB_DIRECT_SINGLE_PROCESS
constexpr static bool wal_allow_buffering = false;
#else
constexpr static bool wal_allow_buffering = true; 
#endif
/** Amount of pages that can be buffered. 
    Increasing this will make the system less reliable. */
#ifdef NOFDB_DIRECT_SINGLE_PROCESS
constexpr static uint64_t wal_buffered_pages = 0;
#else
constexpr static uint64_t wal_buffered_pages = 4; //deprecated
#endif
constexpr static uint64_t wal_buffers_log_num = 100;
/** Outstanding queue depth for each WAL. */
constexpr static uint8_t wal_iodepth = 4;
/** Direct foreground WAL pipeline profile for single-process NoFDB. */
#ifdef NOFDB_DIRECT_SINGLE_PROCESS
constexpr static bool wal_direct_foreground_batch = true;
#else
constexpr static bool wal_direct_foreground_batch = false;
#endif
constexpr static uint32_t wal_direct_pipeline_slot_count = 8;
constexpr static uint64_t wal_direct_pipeline_slot_size = 128 * 1024;
constexpr static uint32_t wal_direct_pipeline_poll_budget = 0;
constexpr static uint64_t foreground_sequence_block_size = 1024;
constexpr static uint64_t foreground_max_immutable_memtable_epochs = 4;
constexpr static uint64_t foreground_max_wal_epochs_per_memtable = 8;
constexpr static uint64_t foreground_queue_capacity = 4096;
constexpr static uint32_t foreground_queue_batch_max_records = 16;
constexpr static uint64_t foreground_queue_batch_max_bytes = 64 * 1024;
constexpr static uint32_t foreground_queue_max_outstanding_batches =
    wal_direct_pipeline_slot_count;

constexpr static bool print_breakdown_recover_time = false;

/** Some DMA memory is claimed for WALs, even WALs are not busy.
    Prevents reallocations. */
constexpr static bool wal_preserve_dma = true; 
constexpr static uint64_t nofdb_thread_num = 32;//max_thread_num
constexpr static uint64_t multiplier_for_single_transmission_data_size = 2048;
constexpr static uint64_t backgroud_thread_num = 2;
constexpr static uint64_t max_write_buffer_size = 64 * 1024 * 1024U;
constexpr static uint64_t batch_processing_multiplier = 1;
constexpr static uint64_t cache_weight = 1024;
constexpr static uint64_t wal_block_size = 4096;
constexpr static bool use_index_cache = true;
constexpr static uint64_t index_cache_weight = 20480;
constexpr static bool insert_cache_while_create_new_sstable = true;
constexpr static bool use_global_index_cache = false;
constexpr static uint64_t init_global_index_cache_size = 150000000;
constexpr static uint64_t use_flatmap_cache = true;
constexpr static uint64_t flatmap_num = 16;
constexpr static uint64_t init_flatmap_l1_cache_size = 10000000;
constexpr static uint64_t init_flatmap_l2_cache_size = 10;
#ifdef NOFDB_CALCULATE_WRITE_AMPLIFICATION
constexpr static bool calculate_write_amplification = true;
#else
constexpr static bool calculate_write_amplification = false;
#endif
constexpr static bool use_hotpoint_cache = false;
constexpr static uint64_t hotpoint_cache_l1_size = 1000;
constexpr static uint64_t hotpoint_cache_l2_size = 100;

/** SSTable Configs */
// config with annotation 'modify' needs customization when doing experiments
/** modify: LBA Space for SSTables */
constexpr static uint64_t lba_space_end = 1470000000U;
// constexpr static uint64_t lba_space_end = 2516582400U;
constexpr static uint64_t lba_capacity = 490000000U;
// constexpr static uint64_t lba_capacity = 838860800U;
// Foreground Memtable striping is intentionally not tied to
// NOFDB_DIRECT_SINGLE_PROCESS. By default all foreground writers use one stripe.
// Defining NOFDB_FOREGROUND_STRIPES_MATCH_THREADS expands the fixed stripe
// layout to one stripe per configured NoFDB foreground thread.
#ifdef NOFDB_FOREGROUND_STRIPES_MATCH_THREADS
static_assert(nofdb_thread_num <= std::numeric_limits<uint8_t>::max(),
              "nofdb_thread_num must fit in uint8_t lower_concurrency");
constexpr static uint8_t lower_concurrency =
    static_cast<uint8_t>(nofdb_thread_num);
#else
constexpr static uint8_t lower_concurrency = 1;
#endif
constexpr static uint64_t lba_space_start = manifest_blocks + (blocks_foreach_wal * wal_count) * lower_concurrency;
/** modify: Amount of concurrent L0 SSTable. Increases parallelism */
/** modify: Amount of LSM-tree levels L0 up to LN */
constexpr static uint8_t level_count = 4; 
/** modify: Size in bytes of a logical block */
constexpr static size_t lba_size = 8192; //deprecated
/** modify: Max size in bytes of the SSTables at each level */
/** SSTables at the same level have the same max size */
constexpr static uint64_t level_sstable_max_size_in_bytes[level_count]{
    16384U * 4096,
    16384U * 4096,
    16384U * 4096,
    16384U * 4096
};
/** Amount of SSTables in L0 before client puts will be stalled. 
    Can stabilise latency. Setting this too high can cause some clients to
    wait for minutes during heavy background I/O. */
constexpr static int L0_slow_down = 512; 
/** Maximum number of concurrent reader threads reading from L0. */
static constexpr uint8_t number_of_concurrent_L0_readers = 4;
/** Maximum number of concurrent reader threads reading from LN. */
static constexpr uint8_t number_of_concurrent_LN_readers = 4;
/** modify: Size of each level before compaction. 
    L0 is in number of SSTables, L1 and up in bytes. */
constexpr static double ss_compact_treshold[level_count]{
    39.,
    4 * 2.56 * 1024. * 1024. * 1024.,
    1.5 * 25.6 * 1024. * 1024. * 1024.,
    256 * 1024. * 1024. * 1024.}; 

constexpr static double reserve_space_multiplier[level_count]{
    1,
    2.,
    2.,
    0.35
};

/** modify: Amount of SSTables in each level */
/** Ensure that array's size is equal to level_count */
constexpr static size_t level_sstable_max_count[level_count]{
    (size_t)(L0_slow_down * reserve_space_multiplier[0]),
    (size_t)(ss_compact_treshold[1] / level_sstable_max_size_in_bytes[1] * reserve_space_multiplier[1]), 
    (size_t)(ss_compact_treshold[2] / level_sstable_max_size_in_bytes[2] * reserve_space_multiplier[2]),
    (size_t)(ss_compact_treshold[3] / level_sstable_max_size_in_bytes[3] * reserve_space_multiplier[3])};
/** A level can containd live and dead tables and this can be more than the treshold. 
    However, at some point in time it is full and compaction is FORCED. 
    This treshold prevents out of space issues. 
    E.g. L0 may not be filled more than 85%. */
constexpr static double ss_compact_treshold_force[level_count]{
    0.85, 0.9, 0.9, 0.9}; 
/** Modifier for each compaction treshold. 
    When size reaches above the compaction treshold, 
    certain compactions might be more important than others. 
    For example, setting a high modifier for 2 causes compactions in 2 to be done first. 
    0 and 1 are ignored as they are handled in a separate thread. */
constexpr static double ss_compact_modifier[level_count]{
    64, 32, 16, 8}; 
/** Maximum size of SSTables in LN. 
    LN tables reserve entire zones, 
    therefore, set to a multitude of approximately n zones */
constexpr static uint64_t max_bytes_sstable_ln = level_sstable_max_size_in_bytes[level_count - 1];
/** modify: Maximum amount of LBAS that can be considered for L0 to LN compaction. Prevents OOM. */
constexpr static uint64_t max_lbas_compaction_l0 = level_sstable_max_size_in_bytes[0] * level_sstable_max_count[0]; 

// Flushes
 /** Allows deferring SSTable writes during flushes to a separate thread. 
     This can allow flushing to continue without waiting on writes to finish.*/
// MODIFIED: true -> false, for testing
constexpr static bool flushes_allow_deferring_writes = false;
/** How many SSTables can be deferred at most. 
    Setting this too high can cause OOM. */
// MODIFIED: 4 -> 0
constexpr static uint8_t flushing_maximum_deferred_writes = 0;

// Compaction
/** If LN tables can be prefetched during compaction. 
    This uses one thread more and some RAM, but can reduce compaction time. */
constexpr static bool compaction_allow_prefetching = true; 
/** How many SSTables can be prefetched at most.
    Setting this too high can cause OOM. */
constexpr static uint8_t compaction_maximum_prefetches = 100;
/** Allows deferring SSTable writes during compaction to a separate thread. 
    This can allow compaction to continue without waiting on writes to finish. */
// MODIFIED: true -> false
constexpr static bool compaction_allow_deferring_writes = false;
/** How many SSTables can be deferred at most.
    Setting this too high can cause OOM. */
// MODIFIED: 6 -> 0
constexpr static uint8_t compaction_maximum_deferred_writes = 0; 
/** Maximum number of tables that are allowed to overlap with grandparent */
constexpr static uint64_t compaction_max_grandparents_overlapping_tables = 10;

// MISC
constexpr static NoFDBLogLevel default_log_level = NoFDBLogLevel::NOFDB_PERF_LEVEL;
/** Maximum amount of channels that can be live. 
    Used to ensure that there is no channel leak. */
constexpr static size_t max_channels = 0x100; 
/** If RLE should be used for SSTables. */
constexpr static bool use_sstable_encoding = true; 
/** RLE max size. */
constexpr static uint32_t max_sstable_encoding = 16;
/** Used for placeholder strings. */
constexpr static const char* deadbeef = "\xaf\xeb\xad\xde"; 

// Configs are asking for trouble
/** max - 1 because we sometimes poll at next level. */
static_assert(level_count > 1 &&
              level_count <
                  std::numeric_limits<uint8_t>::max() -
                      1);  
static_assert(lba_space_end > lba_space_start);
static_assert(blocks_foreach_wal > 128);
static_assert((wal_allow_buffering && wal_buffered_pages > 0) || 
    (!wal_allow_buffering && wal_buffered_pages==0));
static_assert(wal_count > 2);
static_assert(L0_slow_down > 0);
static_assert(number_of_concurrent_L0_readers > 0);
static_assert(number_of_concurrent_LN_readers > 0);
static_assert(sizeof(ss_compact_treshold) == level_count * sizeof(double));
static_assert(sizeof(ss_compact_treshold_force) ==
              level_count * sizeof(double));
static_assert(sizeof(ss_compact_modifier) == level_count * sizeof(double));
static_assert(max_bytes_sstable_ln > 0);
static_assert(max_lbas_compaction_l0 > 0);
static_assert((!flushes_allow_deferring_writes &&
               flushing_maximum_deferred_writes == 0) ||
              (flushes_allow_deferring_writes &&
               flushing_maximum_deferred_writes > 0));
static_assert(
    (!compaction_allow_prefetching && compaction_maximum_prefetches == 0) ||
    (compaction_allow_prefetching && compaction_maximum_prefetches > 0));
static_assert((!compaction_allow_deferring_writes &&
               compaction_maximum_deferred_writes == 0) ||
              (compaction_allow_deferring_writes &&
               compaction_maximum_deferred_writes > 0));
static_assert(max_channels > 0);
static_assert(!use_sstable_encoding || max_sstable_encoding > 0);
static_assert((!insert_cache_while_create_new_sstable) || (insert_cache_while_create_new_sstable && (use_index_cache || use_global_index_cache)),
              "while insert_cache_while_create_new_sstable is true, use_index_cache or use_global_index_cache should be true");
static_assert(!use_global_index_cache || (use_global_index_cache && insert_cache_while_create_new_sstable),
              "while use_global_index_cache is true, insert_cache_while_create_new_sstable should be true");
static_assert((!use_flatmap_cache && !use_global_index_cache) || (use_flatmap_cache && !use_global_index_cache) || (!use_flatmap_cache && use_global_index_cache));
#ifndef TROPICAL_DEBUG
static_assert(default_log_level > NoFDBLogLevel::NOFDB_DEBUG_LEVEL,
              "Debug level can not be set to debug when debug is disabled");
#endif
}  // namespace NoFDBConfig

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_CONFIG_H
