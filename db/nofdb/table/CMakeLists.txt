cmake_minimum_required(VERSION 3.16)
project(nofdb_sstable_test)
message(STATUS "Building using CMake version: ${CMAKE_VERSION}")

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 99)
set(C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS ON)
set(CMAKE_BUILD_TYPE Debug)

# set(CMAKE_BINARY_DIR "${CMAKE_SOURCE_DIR}/bin")
# set(CMAKE_LIB_DIR "${CMAKE_SOURCE_DIR}/lib")
# set(EXECUTABLE_OUTPUT_PATH "${CMAKE_BINARY_DIR}")
# set(LIBRARY_OUTPUT_PATH "${CMAKE_LIB_DIR}")

option(WARNINGS_AS_ERRORS "Treat warnings as errors" OFF)

if (NOT WARNINGS_AS_ERRORS)
    if (MSVC)
        add_compile_options(/WX-)
    else ()
        add_compile_options(-Wno-error)
    endif ()
endif ()

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Werror")

set(CMAKE_INCLUDE_PATH "/usr/include")

add_definitions(
  -DROCKSDB_PLATFORM_POSIX
  -DROCKSDB_LIB_IO_POSIX
  -DOS_LINUX
  -DPRINT_CONTENT
  -DTEST_GET
)

add_definitions(-DROCKSDB_SUPPORT_THREAD_LOCAL)

option(WITH_IOSTATS_CONTEXT "Enable IO stats context" ON)
if (NOT WITH_IOSTATS_CONTEXT)
  add_definitions(-DNIOSTATS_CONTEXT)
endif()

option(WITH_PERF_CONTEXT "Enable perf context" ON)
if (NOT WITH_PERF_CONTEXT)
  add_definitions(-DNPERF_CONTEXT)
endif()

option(WITH_PERF_CONTEXT "Enable perf context" ON)
if (NOT WITH_PERF_CONTEXT)
  add_definitions(-DNPERF_CONTEXT)
endif()


# Modify: 所有头文件路径
include_directories(
    ../../../
    ../../../include
)

# Modify: SPDK 路径在 FindSPDK.cmake 中设置
include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/FindSPDK.cmake")

# 查找 Boost 库
find_package(Boost REQUIRED COMPONENTS system atomic thread container)

if(Boost_FOUND)
    message(STATUS "Boost ${Boost_VERSION} is found")
    message(STATUS "Boost_INCLUDE_DIRS = ${Boost_INCLUDE_DIRS}")
    message(STATUS "Boost_LIBRARIES = ${Boost_LIBRARIES}")
else()
    message(FATAL_ERROR "Boost is not found")
endif()


##### RocksDB 部分 #####

set(GIT_MOD 1)
set(BUILD_DATE "${TS}" CACHE STRING "the time we first built rocksdb")
set(BUILD_VERSION_CC ${CMAKE_BINARY_DIR}/build_version.cc)
configure_file(../../../util/build_version.cc.in ${BUILD_VERSION_CC} @ONLY)
add_library(build_version OBJECT ${BUILD_VERSION_CC})
target_include_directories(build_version PRIVATE ../../../util)

set(SOURCES
        ../../../cache/cache.cc
        ../../../cache/cache_entry_roles.cc
        ../../../cache/cache_key.cc
        ../../../cache/cache_reservation_manager.cc
        ../../../cache/clock_cache.cc
        ../../../cache/lru_cache.cc
        ../../../cache/sharded_cache.cc
        ../../../db/arena_wrapped_db_iter.cc
        ../../../db/blob/blob_fetcher.cc
        ../../../db/blob/blob_file_addition.cc
        ../../../db/blob/blob_file_builder.cc
        ../../../db/blob/blob_file_cache.cc
        ../../../db/blob/blob_file_garbage.cc
        ../../../db/blob/blob_file_meta.cc
        ../../../db/blob/blob_file_reader.cc
        ../../../db/blob/blob_garbage_meter.cc
        ../../../db/blob/blob_log_format.cc
        ../../../db/blob/blob_log_sequential_reader.cc
        ../../../db/blob/blob_log_writer.cc
        ../../../db/blob/prefetch_buffer_collection.cc
        ../../../db/builder.cc
        ../../../db/c.cc
        ../../../db/column_family.cc
        ../../../db/compaction/compaction.cc
        ../../../db/compaction/compaction_iterator.cc
        ../../../db/compaction/compaction_picker.cc
        ../../../db/compaction/compaction_job.cc
        ../../../db/compaction/compaction_picker_fifo.cc
        ../../../db/compaction/compaction_picker_level.cc
        ../../../db/compaction/compaction_picker_universal.cc
        ../../../db/compaction/sst_partitioner.cc
        ../../../db/convenience.cc
        ../../../db/db_filesnapshot.cc
        ../../../db/db_impl/compacted_db_impl.cc
        ../../../db/db_impl/db_impl.cc
        ../../../db/db_impl/db_impl_write.cc
        ../../../db/db_impl/db_impl_compaction_flush.cc
        ../../../db/db_impl/db_impl_files.cc
        ../../../db/db_impl/db_impl_open.cc
        ../../../db/db_impl/db_impl_debug.cc
        ../../../db/db_impl/db_impl_experimental.cc
        ../../../db/db_impl/db_impl_readonly.cc
        ../../../db/db_impl/db_impl_secondary.cc
        ../../../db/db_info_dumper.cc
        ../../../db/db_iter.cc
        ../../../db/dbformat.cc
        ../../../db/error_handler.cc
        ../../../db/event_helpers.cc
        ../../../db/experimental.cc
        ../../../db/external_sst_file_ingestion_job.cc
        ../../../db/file_indexer.cc
        ../../../db/flush_job.cc
        ../../../db/flush_scheduler.cc
        ../../../db/forward_iterator.cc
        ../../../db/import_column_family_job.cc
        ../../../db/internal_stats.cc
        ../../../db/logs_with_prep_tracker.cc
        ../../../db/log_reader.cc
        ../../../db/log_writer.cc
        ../../../db/malloc_stats.cc
        ../../../db/memtable.cc
        ../../../db/memtable_list.cc
        ../../../db/merge_helper.cc
        ../../../db/merge_operator.cc
        ../../../db/output_validator.cc
        ../../../db/periodic_work_scheduler.cc
        ../../../db/range_del_aggregator.cc
        ../../../db/range_tombstone_fragmenter.cc
        ../../../db/repair.cc
        ../../../db/snapshot_impl.cc
        ../../../db/table_cache.cc
        ../../../db/table_properties_collector.cc
        ../../../db/transaction_log_impl.cc
        ../../../db/trim_history_scheduler.cc
        ../../../db/version_builder.cc
        ../../../db/version_edit.cc
        ../../../db/version_edit_handler.cc
        ../../../db/version_set.cc
        ../../../db/wal_edit.cc
        ../../../db/wal_manager.cc
        ../../../db/write_batch.cc
        ../../../db/write_batch_base.cc
        ../../../db/write_controller.cc
        ../../../db/write_thread.cc
        ../../../env/composite_env.cc
        ../../../env/env.cc
        ../../../env/env_chroot.cc
        ../../../env/env_encryption.cc
        ../../../env/file_system.cc
        ../../../env/file_system_tracer.cc
        ../../../env/fs_remap.cc
        ../../../env/mock_env.cc
        ../../../env/unique_id_gen.cc
        ../../../file/delete_scheduler.cc
        ../../../file/file_prefetch_buffer.cc
        ../../../file/file_util.cc
        ../../../file/filename.cc
        ../../../file/line_file_reader.cc
        ../../../file/random_access_file_reader.cc
        ../../../file/read_write_util.cc
        ../../../file/readahead_raf.cc
        ../../../file/sequence_file_reader.cc
        ../../../file/sst_file_manager_impl.cc
        ../../../file/writable_file_writer.cc
        ../../../logging/auto_roll_logger.cc
        ../../../logging/event_logger.cc
        ../../../logging/log_buffer.cc
        ../../../memory/arena.cc
        ../../../memory/concurrent_arena.cc
        ../../../memory/jemalloc_nodump_allocator.cc
        ../../../memory/memkind_kmem_allocator.cc
        ../../../memory/memory_allocator.cc
        ../../../memtable/alloc_tracker.cc
        ../../../memtable/hash_linklist_rep.cc
        ../../../memtable/hash_skiplist_rep.cc
        ../../../memtable/skiplistrep.cc
        ../../../memtable/vectorrep.cc
        ../../../memtable/write_buffer_manager.cc
        ../../../monitoring/histogram.cc
        ../../../monitoring/histogram_windowing.cc
        ../../../monitoring/in_memory_stats_history.cc
        ../../../monitoring/instrumented_mutex.cc
        ../../../monitoring/iostats_context.cc
        ../../../monitoring/perf_context.cc
        ../../../monitoring/perf_level.cc
        ../../../monitoring/persistent_stats_history.cc
        ../../../monitoring/statistics.cc
        ../../../monitoring/thread_status_impl.cc
        ../../../monitoring/thread_status_updater.cc
        ../../../monitoring/thread_status_util.cc
        ../../../monitoring/thread_status_util_debug.cc
        ../../../options/cf_options.cc
        ../../../options/configurable.cc
        ../../../options/customizable.cc
        ../../../options/db_options.cc
        ../../../options/options.cc
        ../../../options/options_helper.cc
        ../../../options/options_parser.cc
        ../../../port/stack_trace.cc
        ../../../table/adaptive/adaptive_table_factory.cc
        ../../../table/block_based/binary_search_index_reader.cc
        ../../../table/block_based/block.cc
        ../../../table/block_based/block_based_filter_block.cc
        ../../../table/block_based/block_based_table_builder.cc
        ../../../table/block_based/block_based_table_factory.cc
        ../../../table/block_based/block_based_table_iterator.cc
        ../../../table/block_based/block_based_table_reader.cc
        ../../../table/block_based/block_builder.cc
        ../../../table/block_based/block_prefetcher.cc
        ../../../table/block_based/block_prefix_index.cc
        ../../../table/block_based/data_block_hash_index.cc
        ../../../table/block_based/data_block_footer.cc
        ../../../table/block_based/filter_block_reader_common.cc
        ../../../table/block_based/filter_policy.cc
        ../../../table/block_based/flush_block_policy.cc
        ../../../table/block_based/full_filter_block.cc
        ../../../table/block_based/hash_index_reader.cc
        ../../../table/block_based/index_builder.cc
        ../../../table/block_based/index_reader_common.cc
        ../../../table/block_based/parsed_full_filter_block.cc
        ../../../table/block_based/partitioned_filter_block.cc
        ../../../table/block_based/partitioned_index_iterator.cc
        ../../../table/block_based/partitioned_index_reader.cc
        ../../../table/block_based/reader_common.cc
        ../../../table/block_based/uncompression_dict_reader.cc
        ../../../table/block_fetcher.cc
        ../../../table/cuckoo/cuckoo_table_builder.cc
        ../../../table/cuckoo/cuckoo_table_factory.cc
        ../../../table/cuckoo/cuckoo_table_reader.cc
        ../../../table/format.cc
        ../../../table/get_context.cc
        ../../../table/iterator.cc
        ../../../table/merging_iterator.cc
        ../../../table/meta_blocks.cc
        ../../../table/persistent_cache_helper.cc
        ../../../table/plain/plain_table_bloom.cc
        ../../../table/plain/plain_table_builder.cc
        ../../../table/plain/plain_table_factory.cc
        ../../../table/plain/plain_table_index.cc
        ../../../table/plain/plain_table_key_coding.cc
        ../../../table/plain/plain_table_reader.cc
        ../../../table/sst_file_dumper.cc
        ../../../table/sst_file_reader.cc
        ../../../table/sst_file_writer.cc
        ../../../table/table_factory.cc
        ../../../table/table_properties.cc
        ../../../table/two_level_iterator.cc
        ../../../table/unique_id.cc
        ../../../test_util/sync_point.cc
        ../../../test_util/sync_point_impl.cc
        ../../../test_util/testutil.cc
        ../../../test_util/transaction_test_util.cc
        ../../../tools/block_cache_analyzer/block_cache_trace_analyzer.cc
        ../../../tools/dump/db_dump_tool.cc
        ../../../tools/io_tracer_parser_tool.cc
        ../../../tools/ldb_cmd.cc
        ../../../tools/ldb_tool.cc
        ../../../tools/sst_dump_tool.cc
        ../../../tools/trace_analyzer_tool.cc
        ../../../trace_replay/block_cache_tracer.cc
        ../../../trace_replay/io_tracer.cc
        ../../../trace_replay/trace_record_handler.cc
        ../../../trace_replay/trace_record_result.cc
        ../../../trace_replay/trace_record.cc
        ../../../trace_replay/trace_replay.cc
        ../../../util/coding.cc
        ../../../util/compaction_job_stats_impl.cc
        ../../../util/comparator.cc
        ../../../util/compression_context_cache.cc
        ../../../util/concurrent_task_limiter_impl.cc
        ../../../util/crc32c.cc
        ../../../util/dynamic_bloom.cc
        ../../../util/hash.cc
        ../../../util/murmurhash.cc
        ../../../util/random.cc
        ../../../util/rate_limiter.cc
        ../../../util/ribbon_config.cc
        ../../../util/slice.cc
        ../../../util/file_checksum_helper.cc
        ../../../util/status.cc
        ../../../util/string_util.cc
        ../../../util/thread_local.cc
        ../../../util/threadpool_imp.cc
        ../../../util/xxhash.cc
        ../../../utilities/backupable/backupable_db.cc
        ../../../utilities/blob_db/blob_compaction_filter.cc
        ../../../utilities/blob_db/blob_db.cc
        ../../../utilities/blob_db/blob_db_impl.cc
        ../../../utilities/blob_db/blob_db_impl_filesnapshot.cc
        ../../../utilities/blob_db/blob_dump_tool.cc
        ../../../utilities/blob_db/blob_file.cc
        ../../../utilities/cache_dump_load.cc
        ../../../utilities/cache_dump_load_impl.cc
        ../../../utilities/cassandra/cassandra_compaction_filter.cc
        ../../../utilities/cassandra/format.cc
        ../../../utilities/cassandra/merge_operator.cc
        ../../../utilities/checkpoint/checkpoint_impl.cc
        ../../../utilities/compaction_filters.cc
        ../../../utilities/compaction_filters/remove_emptyvalue_compactionfilter.cc
        ../../../utilities/counted_fs.cc
        ../../../utilities/debug.cc
        ../../../utilities/env_mirror.cc
        ../../../utilities/env_timed.cc
        ../../../utilities/fault_injection_env.cc
        ../../../utilities/fault_injection_fs.cc
        ../../../utilities/fault_injection_secondary_cache.cc
        ../../../utilities/leveldb_options/leveldb_options.cc
        ../../../utilities/memory/memory_util.cc
        ../../../utilities/merge_operators.cc
        ../../../utilities/merge_operators/bytesxor.cc
        ../../../utilities/merge_operators/max.cc
        ../../../utilities/merge_operators/put.cc
        ../../../utilities/merge_operators/sortlist.cc
        ../../../utilities/merge_operators/string_append/stringappend.cc
        ../../../utilities/merge_operators/string_append/stringappend2.cc
        ../../../utilities/merge_operators/uint64add.cc
        ../../../utilities/object_registry.cc
        ../../../utilities/option_change_migration/option_change_migration.cc
        ../../../utilities/options/options_util.cc
        ../../../utilities/persistent_cache/block_cache_tier.cc
        ../../../utilities/persistent_cache/block_cache_tier_file.cc
        ../../../utilities/persistent_cache/block_cache_tier_metadata.cc
        ../../../utilities/persistent_cache/persistent_cache_tier.cc
        ../../../utilities/persistent_cache/volatile_tier_impl.cc
        ../../../utilities/simulator_cache/cache_simulator.cc
        ../../../utilities/simulator_cache/sim_cache.cc
        ../../../utilities/table_properties_collectors/compact_on_deletion_collector.cc
        ../../../utilities/trace/file_trace_reader_writer.cc
        ../../../utilities/trace/replayer_impl.cc
        ../../../utilities/transactions/lock/lock_manager.cc
        ../../../utilities/transactions/lock/point/point_lock_tracker.cc
        ../../../utilities/transactions/lock/point/point_lock_manager.cc
        ../../../utilities/transactions/lock/range/range_tree/range_tree_lock_manager.cc
        ../../../utilities/transactions/lock/range/range_tree/range_tree_lock_tracker.cc
        ../../../utilities/transactions/optimistic_transaction_db_impl.cc
        ../../../utilities/transactions/optimistic_transaction.cc
        ../../../utilities/transactions/pessimistic_transaction.cc
        ../../../utilities/transactions/pessimistic_transaction_db.cc
        ../../../utilities/transactions/snapshot_checker.cc
        ../../../utilities/transactions/transaction_base.cc
        ../../../utilities/transactions/transaction_db_mutex_impl.cc
        ../../../utilities/transactions/transaction_util.cc
        ../../../utilities/transactions/write_prepared_txn.cc
        ../../../utilities/transactions/write_prepared_txn_db.cc
        ../../../utilities/transactions/write_unprepared_txn.cc
        ../../../utilities/transactions/write_unprepared_txn_db.cc
        ../../../utilities/ttl/db_ttl_impl.cc
        ../../../utilities/wal_filter.cc
        ../../../utilities/write_batch_with_index/write_batch_with_index.cc
        ../../../utilities/write_batch_with_index/write_batch_with_index_internal.cc)

list(APPEND SOURCES
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/concurrent_tree.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/keyrange.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/lock_request.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/locktree.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/manager.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/range_buffer.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/treenode.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/txnid_set.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/locktree/wfg.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/standalone_port.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/util/dbt.cc
  ../../../utilities/transactions/lock/range/range_tree/lib/util/memarena.cc)

list(APPEND SOURCES
  ../../../port/port_posix.cc
  ../../../env/env_posix.cc
  ../../../env/fs_posix.cc
  ../../../env/io_posix.cc)

##### End #####

# 全局加入 Boost 头文件
include_directories(${Boost_INCLUDE_DIRS})
# 全局加入 SPDK 头文件
include_directories(${SPDK_INCLUDE_DIRS})
GET_DIRECTORY_PROPERTY(DIR_INCLUDE_DIRS INCLUDE_DIRECTORIES)
MESSAGE(STATUS "All include directories: ${DIR_INCLUDE_DIRS}")

# 直接遍历加入 SPDK 所有静态库
file(GLOB SPDK_STATIC_LIBS ${SPDK_DIR}/build/lib/*.a)

# 遍历 table 及子目录下的所有源文件
file(GLOB_RECURSE TABLE_SOURCES "${CMAKE_SOURCE_DIR}/*.cc")
# 分成 manager_sources 和 iterator_sources
set(MANAGER_SOURCES ${TABLE_SOURCES})
list(REMOVE_ITEM MANAGER_SOURCES "${CMAKE_SOURCE_DIR}/sstable_iterator_test.cc")
set(ITERATOR_SOURCES ${TABLE_SOURCES})
list(REMOVE_ITEM ITERATOR_SOURCES "${CMAKE_SOURCE_DIR}/sstable_manager_test.cc")

# sstable_manager_test
add_executable(sstable_manager_test 
                                    ${MANAGER_SOURCES}
                                    ../space/nof_append_log.cc
                                    ../space/nof_log.cc
                                    ../space/nof_log_buffer.cc
                                    ../space/nof_log_common.cc
                                    ../space/nof_log_status.cc
                                    ../space/nofdb_sstable_allocator.cc
                                    ../io/nof_client.cc
                                    ../io/nof_initiator.cc
                                    ../io/nof_op.cc
                                    ../io/nof_conn.cc
                                    ../utils/nofdb_logger.cc
                                    ../utils/nofdb_diagnostics.cc
                                    ../memtable/nofdb_memtable.cc
                                    ${SOURCES})
                                    # $<TARGET_OBJECTS:build_version>)
# -Wl,--whole-archive
# -Wl,--no-whole-archive
# 这两个标签很重要
target_link_libraries(sstable_manager_test PRIVATE 
                      ${SPDK_LIBRARY_DEPENDENCIES}
                      -pthread
                      ${SPDK_STATIC_LIBS}
                      -l:libisal_crypto.a
                      -l:libisal.a
                      -l:libssl.a
                      -l:libcrypto.a
                      Boost::atomic
                      Boost::container
                      Boost::system
                      Boost::thread
                      )

# sstable_iterator_test
add_executable(sstable_iterator_test 
                                     ${ITERATOR_SOURCES}
                                     ../space/nof_append_log.cc
                                     ../space/nof_log.cc
                                     ../space/nof_log_buffer.cc
                                     ../space/nof_log_common.cc
                                     ../space/nof_log_status.cc
                                     ../space/nofdb_sstable_allocator.cc
                                     ../io/nof_client.cc
                                     ../io/nof_initiator.cc
                                     ../io/nof_op.cc
                                     ../io/nof_conn.cc
                                     ../utils/nofdb_logger.cc
                                     ../utils/nofdb_diagnostics.cc
                                     ../memtable/nofdb_memtable.cc
                                     ${SOURCES})
                                     # $<TARGET_OBJECTS:build_version>)
target_link_libraries(sstable_iterator_test PRIVATE 
                      ${SPDK_LIBRARY_DEPENDENCIES}
                      -pthread
                      ${SPDK_STATIC_LIBS}
                      -l:libisal_crypto.a
                      -l:libisal.a
                      -l:libssl.a
                      -l:libcrypto.a
                      Boost::atomic
                      Boost::container
                      Boost::system
                      Boost::thread
                      )
