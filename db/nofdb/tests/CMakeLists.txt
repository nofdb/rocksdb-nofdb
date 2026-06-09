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
include("${CMAKE_CURRENT_SOURCE_DIR}/../table/cmake/FindSPDK.cmake")

set(NOF_SOURCES 
  ../io/nof_client.cc
  ../io/nof_conn.cc
  ../io/nof_initiator.cc
  ../io/nof_op.cc)

include_directories(
  ${CMAKE_CURRENT_BINARY_DIR}
  ${SPDK_INCLUDE_DIRS}
  ${CMAKE_SOURCE_DIR}/../../..) # tests/nofdb/db/rocksdb

add_executable(nof_client_test
  nof_client_test.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_client_test PRIVATE
  ${SPDK_LIBRARY_DEPENDENCIES}
  Boost::atomic Boost::container Boost::system
  pthread dl crypto
)

add_executable(nof_sync_client_test
nof_sync_client_test.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_sync_client_test PRIVATE
  ${SPDK_LIBRARY_DEPENDENCIES}
  Boost::atomic Boost::container Boost::system
  pthread dl crypto
)

add_executable(nof_function
  nof_function.cc
  ${NOF_SOURCES}
)

target_link_libraries(nof_function PRIVATE
  ${SPDK_LIBRARY_DEPENDENCIES}
  Boost::atomic Boost::container Boost::system
  pthread dl
)
