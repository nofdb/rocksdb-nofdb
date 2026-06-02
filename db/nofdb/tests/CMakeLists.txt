cmake_minimum_required(VERSION 3.14)
project(nof_engine_test)

# require c++17
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 99)
set(C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS ON)

set(CMAKE_INCLUDE_PATH "/usr/include")
set(CMAKE_LIBRARY_PATH "/usr/lib64")

include(FindThreads)

set(BOOST_ROOT "/usr/lib64")
find_package(Boost REQUIRED COMPONENTS atomic container system)

set(dpdk_dep
  rte_eal rte_mempool rte_mempool_ring rte_ring rte_ethdev rte_pci
  rte_kvargs rte_timer rte_log rte_bus_pci
)

set(spdk_dep
  spdk_conf spdk_env_dpdk spdk_event_nvmf spdk_event_bdev spdk_event_accel
  spdk_event_vmd spdk_event_iobuf spdk_event_scheduler spdk_event_sock spdk_event
  spdk_init spdk_env_dpdk_rpc spdk_nvmf spdk_bdev spdk_notify
  spdk_bdev_malloc spdk_bdev_null spdk_bdev_nvme spdk_bdev_passthru spdk_bdev_lvol
  spdk_bdev_raid spdk_accel spdk_accel_ioat spdk_ioat spdk_bdev_error
  spdk_bdev_gpt spdk_bdev_split spdk_bdev_delay spdk_bdev_zone_block spdk_blobfs_bdev
  spdk_nvme spdk_sock spdk_sock_posix spdk_dma spdk_bdev_aio 
  spdk_bdev_ftl spdk_ftl spdk_bdev_virtio spdk_virtio spdk_thread spdk_trace
  spdk_vfio_user spdk_rdma spdk_rpc spdk_jsonrpc spdk_json
  spdk_util spdk_log
  spdk_event_nbd spdk_nbd spdk_scheduler_dpdk_governor spdk_scheduler_dynamic spdk_scheduler_gscheduler
)

set(NOF_SOURCES 
  ../io/nof_client.cc
  ../io/nof_conn.cc
  ../io/nof_initiator.cc
  ../io/nof_op.cc)

include_directories(
  ${CMAKE_CURRENT_BINARY_DIR}
  ${CMAKE_SOURCE_DIR}/../../..) # tests/nofdb/db/rocksdb

add_executable(nof_client_test
  nof_client_test.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_client_test PRIVATE
  ${spdk_dep}
  ${dpdk_dep}
  Boost::atomic Boost::container Boost::system
  pthread dl crypto
    -Wl,--no-as-needed
  -lisal
  -lisal_crypto
  -lssl
  -lcrypto
  -Wl,--as-needed
)

add_executable(nof_sync_client_test
nof_sync_client_test.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_sync_client_test PRIVATE
  ${spdk_dep}
  ${dpdk_dep}
  Boost::atomic Boost::container Boost::system
  pthread dl crypto
    -Wl,--no-as-needed
  -lisal
  -lisal_crypto
  -lssl
  -lcrypto
  -Wl,--as-needed
)

add_executable(nof_function
  nof_function.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_function PRIVATE
  ${spdk_dep}
  ${dpdk_dep}
  Boost::atomic Boost::container Boost::system
  pthread dl
  -Wl,--no-as-needed
  -lisal
  -lisal_crypto
  -lssl
  -lcrypto
  -Wl,--as-needed
)