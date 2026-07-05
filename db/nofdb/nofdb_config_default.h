#ifndef NOFDB_CONFIG_H
#define NOFDB_CONFIG_H

#include <stddef.h>
#include <stdint.h>
#include <vector>

#include <limits>

#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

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

// CloudLab c6525-100g nodes expose logical CPUs 0-63. Keep core 0 for the
// colocated SPDK target and core 1 for the initiator, then keep foreground and
// background polling cores disjoint under the default 32-owner profile.
constexpr static const char* core_id_str =
    "3 5 7 9 11 13 15 17 19 21 23 25 27 29 31 "
    "35 37 39 41 43 45 47 49 51 53 55 57 59 61 63 2 4";

/** Initiator CPU */
// use cpu core_id = 1
constexpr static int initiator_core_id = 1;
constexpr static uint8_t aux_initiator_num = 0;
constexpr static uint8_t aux_initiator_core_ids[aux_initiator_num]{};

// The initiator foreground path currently busy-polls.
constexpr static bool initiator_polling_sleep = false;

// Client SPDK process shm id. The colocated replica is accessed through PCIe in
// this process; remote nvmf_tgt processes use a separate shm id in the harness.
constexpr static const int shm_id = 100;
// SPDK/DPDK hugepage memory budget in MiB. This is the memory pool used by
// SPDK DMA allocations such as spdk_dma_zmalloc(), not the process heap.
constexpr static int spdk_env_mem_size_mb = 32768;
// Keep the runtime queue deep enough for queued owner workers without
// over-provisioning RDMA target resources. T7 currently exercises QD<=8 per
// owner, and raw SPDK validation uses queue size 128 as the stable baseline.
constexpr static uint32_t nof_nvme_io_queue_size = 128;
constexpr static uint32_t nof_nvme_io_queue_requests = 1024;

/** brpc RDMA */
constexpr static bool public_use_rdma = false;
constexpr static bool cluster_use_rdma = false;

/** SPDK Configs */
//constexpr static const char* server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:10.10.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:10.10.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
// In the NoFDB smoke topology the client is colocated with target0. Access the
// colocated replica through local PCIe and keep remote replicas on RDMA; RDMA
// loopback on the colocated mlx5 device has caused device health recovery.
constexpr static const char* server_addrs = "0,trtype:PCIe traddr:0000:43:00.0|1,trtype:rdma adrfam:IPv4 traddr:192.168.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:192.168.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
constexpr static const char* rpc_server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:192.168.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0|1,trtype:rdma adrfam:IPv4 traddr:192.168.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1|2,trtype:rdma adrfam:IPv4 traddr:192.168.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";
/** For server rep */
// constexpr static const char* server_addrs = "0,trtype:rdma adrfam:IPv4 traddr:10.10.1.2 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:0";
// constexpr static const char* server_addrs = "1,trtype:rdma adrfam:IPv4 traddr:10.10.1.3 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1";
// constexpr static const char* server_addrs = "2,trtype:rdma adrfam:IPv4 traddr:10.10.1.4 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:2";

constexpr static const uint64_t node_num = 3;
constexpr static uint64_t wal_block_size = 4096;

/** Disk space reserved for NoFDB metadata current pointers and ring log. */
constexpr static uint64_t metadata_reserved_bytes =
    2ULL * 1024 * 1024 * 1024;
constexpr static uint64_t metadata_reserved_blocks =
    metadata_reserved_bytes / wal_block_size;
/** Maximum size of one encoded metadata checkpoint/delta I/O buffer. */
constexpr static uint64_t metadata_record_dma_buffer_size =
    16ULL * 1024 * 1024;
constexpr static uint64_t metadata_checkpoint_delta_interval = 256;
constexpr static uint64_t metadata_max_delta_record_budget_bytes =
    1ULL * 1024 * 1024;

// WAL options
/** Amount of blocks for each WAL */
#ifdef NOFDB_LOCAL_PROCESS_PROFILE
constexpr static size_t blocks_foreach_wal = 1048576U;
#else
constexpr static size_t blocks_foreach_wal = 196608U;
#endif
/** Amount of WALs on one zone region */
#ifdef NOFDB_LOCAL_PROCESS_PROFILE
constexpr static size_t wal_count = 11;
#else
constexpr static size_t wal_count = 3;
#endif
/** Amount of blocks of each concurrency */
constexpr static size_t  wal_manager_count = wal_count;
/** Outstanding queue depth for each WAL. */
constexpr static uint8_t wal_iodepth = 4;
/** Foreground WAL pipeline profile for local-process NoFDB evaluation. */
#ifdef NOFDB_LOCAL_PROCESS_PROFILE
constexpr static bool wal_foreground_pipeline_enabled = true;
#else
constexpr static bool wal_foreground_pipeline_enabled = false;
#endif
constexpr static uint32_t wal_foreground_pipeline_slot_count = 8;
// Twitter trace values can exceed 64KiB; keep the foreground WAL slot large
// enough for one variable-size request plus WAL framing/alignment.
constexpr static uint64_t wal_foreground_pipeline_slot_size = 1024 * 1024;
constexpr static uint32_t wal_foreground_pipeline_poll_budget = 0;
// Optional sync=false WAL buffer mode. Keep it opt-in so the default foreground
// path remains the no-buffer WAL pipeline unless a test/profile explicitly
// defines NOFDB_WAL_BUFFERED_NVMEOF_MODE at build time.
#ifdef NOFDB_WAL_BUFFERED_NVMEOF_MODE
constexpr static bool wal_buffered_nvmeof_enabled = true;
#else
constexpr static bool wal_buffered_nvmeof_enabled = false;
#endif
constexpr static uint32_t wal_buffer_page_size = 4096;
constexpr static uint32_t wal_buffer_reserved_pages_per_owner = 256;
constexpr static uint32_t wal_buffer_max_submitted_pages_per_owner = 128;
constexpr static uint32_t wal_buffer_idle_poll_threshold = 0;
constexpr static uint64_t foreground_sequence_block_size = 1024;
constexpr static uint64_t foreground_max_immutable_memtable_epochs = 4;
constexpr static uint64_t foreground_max_wal_epochs_per_memtable = 8;
constexpr static uint64_t foreground_queue_capacity = 4096;
constexpr static uint32_t foreground_queue_batch_max_records = 16;
constexpr static uint64_t foreground_queue_batch_max_bytes = 1024 * 1024;
constexpr static uint32_t foreground_queue_max_outstanding_batches =
    wal_foreground_pipeline_slot_count;

constexpr static bool print_breakdown_recover_time = false;

/** Some DMA memory is claimed for WALs, even WALs are not busy.
    Prevents reallocations. */
constexpr static bool wal_preserve_dma = true; 
constexpr static uint64_t nofdb_thread_num = 32;//max_thread_num
constexpr static uint64_t multiplier_for_single_transmission_data_size = 2048;
constexpr static uint64_t backgroud_thread_num = 2;
constexpr static uint32_t background_polling_worker_count = 1;
constexpr static uint32_t background_polling_expected_max_worker_count = 3;
constexpr static uint32_t background_polling_max_worker_count = 8;
// Ordered core pool for background polling workers. The runtime uses the first
// background_polling_worker_count entries and validates the list against the
// hard maximum.
constexpr static const char* background_polling_worker_core_id_str =
    "6 8 10 12 14 16 18 20";
constexpr static bool background_polling_require_worker_affinity = true;
constexpr static uint64_t memtable_target_size_bytes = 64 * 1024 * 1024U;
constexpr static uint64_t batch_processing_multiplier = 1;
constexpr static uint64_t cache_weight = 1024;
constexpr static bool enable_read_kv_cache = true;
constexpr static uint64_t read_kv_cache_read_capacity_entries_per_owner = 1000;
constexpr static uint64_t
    read_kv_cache_recent_write_capacity_entries_per_owner = 1000;
constexpr static uint64_t read_kv_cache_capacity_entries_per_owner =
    read_kv_cache_read_capacity_entries_per_owner +
    read_kv_cache_recent_write_capacity_entries_per_owner;
// Compile-time read-path aggregate latency monitor. Keep this disabled for
// formal performance runs because it adds one steady-clock read at every
// instrumented stage.
constexpr static bool enable_read_path_latency_monitor = false;
#ifdef NOFDB_CALCULATE_WRITE_AMPLIFICATION
constexpr static bool calculate_write_amplification = true;
#else
constexpr static bool calculate_write_amplification = false;
#endif
/** SSTable Configs */
// config with annotation 'modify' needs customization when doing experiments
/** modify: LBA Space for SSTables */
constexpr static uint64_t lba_space_end = 1470000000U;
// constexpr static uint64_t lba_space_end = 2516582400U;
#ifdef NOFDB_EVAL11_RECOVERY_LARGE_SST_POOL
constexpr static uint64_t lba_capacity = lba_space_end;
#else
constexpr static uint64_t lba_capacity = 490000000U;
#endif
// constexpr static uint64_t lba_capacity = 838860800U;
// Foreground Memtable striping is intentionally not tied to
// NOFDB_LOCAL_PROCESS_PROFILE. By default all foreground writers use one stripe.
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
// The persistent LBA layout must reserve WAL space for the maximum foreground
// owner count that a run may open. This is intentionally separate from
// lower_concurrency: lower_concurrency controls L0 storage stripes, while T7
// may compare one and two foreground owner workers on the same one-stripe SST
// layout. Runtime owner count must not exceed this capacity.
#ifdef NOFDB_FOREGROUND_STRIPES_MATCH_THREADS
constexpr static uint8_t foreground_owner_layout_capacity = lower_concurrency;
#elif defined(NOFDB_LOCAL_PROCESS_PROFILE)
constexpr static uint8_t foreground_owner_layout_capacity = 2;
#else
constexpr static uint8_t foreground_owner_layout_capacity = lower_concurrency;
#endif
constexpr static uint64_t lba_space_start =
    metadata_reserved_blocks +
    (blocks_foreach_wal * wal_count) * foreground_owner_layout_capacity;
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
    100.,
    4 * 2.56 * 1024. * 1024. * 1024.,
    1.5 * 25.6 * 1024. * 1024. * 1024.,
    256 * 1024. * 1024. * 1024.}; 

constexpr static bool enable_l0_idle_compaction = true;
constexpr static uint64_t l0_idle_compaction_min_files = 8;
constexpr static uint64_t l0_idle_compaction_idle_window_us = 2000000;
constexpr static uint64_t l0_idle_compaction_cooldown_us = 1000000;

#ifdef NOFDB_EVAL11_RECOVERY_LARGE_SST_POOL
constexpr static double l3_reserve_space_multiplier = 1.5;
#else
constexpr static double l3_reserve_space_multiplier = 0.35;
#endif
constexpr static double reserve_space_multiplier[level_count]{
    1,
    2.,
    2.,
    l3_reserve_space_multiplier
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
constexpr static uint32_t background_total_io_qd = 64;
constexpr static uint32_t background_flush_io_qd = 16;
constexpr static uint32_t background_compaction_read_io_qd = 16;
constexpr static uint32_t background_compaction_write_io_qd = 16;
constexpr static uint32_t background_metadata_io_qd = 2;
#ifndef NOFDB_BACKGROUND_CHUNKED_WRITE
#define NOFDB_BACKGROUND_CHUNKED_WRITE 1
#endif
#if NOFDB_BACKGROUND_CHUNKED_WRITE
constexpr static bool background_chunked_write_enabled = true;
#else
constexpr static bool background_chunked_write_enabled = false;
#endif
constexpr static uint32_t background_write_chunk_bytes = 128 * 1024;
constexpr static uint32_t background_write_chunk_pipeline_depth_per_handle = 16;
constexpr static uint32_t background_compaction_task_concurrency_per_worker = 3;
constexpr static uint32_t background_compaction_read_dma_buffers_per_task = 2;
constexpr static uint32_t background_compaction_write_dma_buffers_per_task = 1;
constexpr static uint64_t background_compaction_stream_window_bytes =
    2 * 1024 * 1024;
constexpr static uint64_t background_wal_reset_window_bytes =
    background_compaction_stream_window_bytes;
constexpr static uint32_t background_compaction_stream_buffers_per_input = 2;
constexpr static uint64_t background_compaction_stream_spill_bytes =
    2 * 1024 * 1024;
constexpr static uint64_t background_metadata_dma_buffer_size =
    metadata_record_dma_buffer_size;
constexpr static uint64_t background_dma_pool_min_bytes_per_worker =
    2ULL * 1024 * 1024 * 1024;
constexpr static uint32_t background_io_pool_capacity = background_total_io_qd;
constexpr static uint64_t background_read_window_dma_buffer_size =
    background_compaction_stream_window_bytes >
            background_metadata_dma_buffer_size
        ? background_compaction_stream_window_bytes
        : background_metadata_dma_buffer_size;
constexpr static uint64_t background_output_sstable_dma_buffer_size =
    max_bytes_sstable_ln;
constexpr static uint32_t background_read_window_dma_buffer_count = 128;
constexpr static uint32_t background_output_sstable_dma_buffer_count = 16;
constexpr static uint64_t background_io_dma_buffer_alignment = wal_block_size;
constexpr static uint32_t background_task_pool_capacity = 128;
// Per-worker metadata commit inbox capacity into background worker 0.
constexpr static uint32_t background_commit_queue_capacity = 32;
/** modify: Maximum amount of LBAS that can be considered for L0 to LN compaction. Prevents OOM. */
constexpr static uint64_t max_lbas_compaction_l0 = level_sstable_max_size_in_bytes[0] * level_sstable_max_count[0]; 

// Compaction
/** If LN tables can be prefetched during compaction. 
    This uses one thread more and some RAM, but can reduce compaction time. */
constexpr static bool compaction_allow_prefetching = true; 
/** How many SSTables can be prefetched at most.
    Setting this too high can cause OOM. */
constexpr static uint8_t compaction_maximum_prefetches = 100;
/** Maximum number of tables that are allowed to overlap with grandparent */
constexpr static uint64_t compaction_max_grandparents_overlapping_tables = 10;

// MISC
constexpr static NoFDBLogLevel default_log_level = NoFDBLogLevel::NOFDB_PERF_LEVEL;
/** Maximum amount of channels that can be live. 
    Used to ensure that there is no channel leak. */
constexpr static size_t max_channels = 0x100; 
/** Restart interval for canonical compressed SSTables. */
constexpr static uint32_t max_sstable_encoding = 16;
/** Used for placeholder strings. */
constexpr static const char* deadbeef = "\xaf\xeb\xad\xde"; 

// Configs are asking for trouble
/** max - 1 because we sometimes poll at next level. */
static_assert(level_count > 1 &&
              level_count <
                  std::numeric_limits<uint8_t>::max() -
                      1);  
static_assert(metadata_reserved_bytes % wal_block_size == 0);
static_assert(metadata_reserved_blocks > 2);
static_assert(metadata_record_dma_buffer_size > 0);
static_assert(metadata_record_dma_buffer_size % wal_block_size == 0);
static_assert(metadata_record_dma_buffer_size <=
              std::numeric_limits<uint32_t>::max());
static_assert(metadata_checkpoint_delta_interval > 0);
static_assert(metadata_max_delta_record_budget_bytes > 0);
static_assert(metadata_max_delta_record_budget_bytes % wal_block_size == 0);
static_assert(metadata_reserved_bytes >=
              4 * (metadata_record_dma_buffer_size +
                   metadata_checkpoint_delta_interval *
                       metadata_max_delta_record_budget_bytes));
static_assert(lba_space_end > lba_space_start);
static_assert(blocks_foreach_wal > 128);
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
static_assert(
    (!compaction_allow_prefetching && compaction_maximum_prefetches == 0) ||
    (compaction_allow_prefetching && compaction_maximum_prefetches > 0));
static_assert(max_channels > 0);
static_assert(background_polling_worker_count > 0);
static_assert(background_polling_max_worker_count > 0);
static_assert(background_polling_worker_count <=
              background_polling_max_worker_count);
static_assert(background_polling_expected_max_worker_count <=
              background_polling_max_worker_count);
static_assert(background_polling_max_worker_count <= 8);
static_assert(background_total_io_qd >=
              background_flush_io_qd + background_compaction_read_io_qd +
                  background_compaction_write_io_qd +
                  background_metadata_io_qd);
static_assert(background_io_pool_capacity > 0);
static_assert(background_io_pool_capacity >= background_total_io_qd);
static_assert(background_read_window_dma_buffer_count > 0);
static_assert(background_output_sstable_dma_buffer_count > 0);
static_assert(background_read_window_dma_buffer_size > 0);
static_assert(background_output_sstable_dma_buffer_size > 0);
static_assert(background_read_window_dma_buffer_size >= wal_block_size);
static_assert(background_read_window_dma_buffer_size >=
              background_compaction_stream_window_bytes);
static_assert(background_write_chunk_bytes > 0);
static_assert(background_write_chunk_pipeline_depth_per_handle > 0);
static_assert(background_write_chunk_bytes % wal_block_size == 0);
static_assert(background_read_window_dma_buffer_size >=
              background_metadata_dma_buffer_size);
static_assert(background_output_sstable_dma_buffer_size >=
              max_bytes_sstable_ln);
static_assert(background_io_dma_buffer_alignment > 0);
static_assert(background_read_window_dma_buffer_size %
                  background_io_dma_buffer_alignment ==
              0);
static_assert(background_output_sstable_dma_buffer_size %
                  background_io_dma_buffer_alignment ==
              0);
static_assert(background_read_window_dma_buffer_count *
                      background_read_window_dma_buffer_size +
                  background_output_sstable_dma_buffer_count *
                      background_output_sstable_dma_buffer_size >=
              background_dma_pool_min_bytes_per_worker);
static_assert(background_task_pool_capacity > 0);
static_assert(background_commit_queue_capacity > 0);
static_assert(background_compaction_stream_window_bytes > 0);
static_assert(background_compaction_stream_window_bytes % wal_block_size == 0);
static_assert(background_wal_reset_window_bytes > 0);
static_assert(background_wal_reset_window_bytes % wal_block_size == 0);
static_assert(background_wal_reset_window_bytes <=
              background_read_window_dma_buffer_size);
static_assert(background_wal_reset_window_bytes <=
              std::numeric_limits<uint32_t>::max());
static_assert(background_metadata_dma_buffer_size > 0);
static_assert(background_metadata_dma_buffer_size % wal_block_size == 0);
static_assert(background_compaction_stream_buffers_per_input >= 1);
static_assert(background_compaction_stream_buffers_per_input <=
              background_compaction_read_dma_buffers_per_task);
static_assert(background_compaction_stream_spill_bytes > 0);
static_assert(max_sstable_encoding > 0);
static_assert(read_kv_cache_capacity_entries_per_owner > 0);
static_assert(read_kv_cache_read_capacity_entries_per_owner > 0);
static_assert(l0_idle_compaction_min_files > 0);
static_assert(l0_idle_compaction_idle_window_us > 0);
static_assert(l0_idle_compaction_cooldown_us > 0);
#ifndef TROPICAL_DEBUG
static_assert(default_log_level > NoFDBLogLevel::NOFDB_DEBUG_LEVEL,
              "Debug level can not be set to debug when debug is disabled");
#endif
}  // namespace NoFDBConfig

}  // namespace ROCKSDB_NAMESPACE

#endif // NOFDB_CONFIG_H
