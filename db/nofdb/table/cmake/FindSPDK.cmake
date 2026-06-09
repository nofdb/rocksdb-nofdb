# Override to use different location for SPDK.
if(DEFINED SPDK_DIR AND NOT "${SPDK_DIR}" STREQUAL "")
    set(SPDK_DIR "${SPDK_DIR}")
elseif(DEFINED NOFDB_SPDK_ROOT AND NOT "${NOFDB_SPDK_ROOT}" STREQUAL "")
    set(SPDK_DIR "${NOFDB_SPDK_ROOT}")
elseif(DEFINED ENV{SPDK_DIR})
    set(SPDK_DIR "$ENV{SPDK_DIR}")
elseif(DEFINED ENV{NOFDB_EVAL_SPDK_ROOT})
    set(SPDK_DIR "$ENV{NOFDB_EVAL_SPDK_ROOT}")
elseif(DEFINED ENV{NOFDB_EVAL_REMOTE_REPO})
    set(SPDK_DIR "$ENV{NOFDB_EVAL_REMOTE_REPO}/deps/spdk-nofdb")
else()
    message(FATAL_ERROR "Set SPDK_DIR, NOFDB_SPDK_ROOT, NOFDB_EVAL_SPDK_ROOT, or NOFDB_EVAL_REMOTE_REPO so SPDK resolves to deps/spdk-nofdb")
endif()
message("looking for SPDK in ${SPDK_DIR}")

find_package(PkgConfig REQUIRED)
if(NOT PKG_CONFIG_FOUND)
    message(FATAL_ERROR "pkg-config command not found!" )
endif()

# Needed to ensure that PKG_CONFIG also looks at our SPDK installation.
set(SPDK_PKG_CONFIG_PATH "${SPDK_DIR}/build/lib/pkgconfig")
if(NOT IS_DIRECTORY "${SPDK_PKG_CONFIG_PATH}")
    message(FATAL_ERROR "SPDK pkg-config directory not found: ${SPDK_PKG_CONFIG_PATH}. Build SPDK before configuring NoFDB.")
endif()
set(ENV{PKG_CONFIG_PATH} "$ENV{PKG_CONFIG_PATH}:${SPDK_PKG_CONFIG_PATH}")
message("Looking for SPDK packages...")
pkg_check_modules(SPDK REQUIRED spdk_nvme spdk_env_dpdk)
pkg_check_modules(SYS REQUIRED spdk_syslibs)

set(SPDK_INCLUDE_DIRS "${SPDK_INCLUDE_DIRS}")

execute_process(
    COMMAND "${PKG_CONFIG_EXECUTABLE}" --libs spdk_nvme spdk_env_dpdk
    OUTPUT_VARIABLE SPDK_PKG_LIBS_RAW
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE SPDK_PKG_LIBS_RESULT
)
execute_process(
    COMMAND "${PKG_CONFIG_EXECUTABLE}" --libs --static spdk_syslibs
    OUTPUT_VARIABLE SPDK_PKG_SYS_LIBS_RAW
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE SPDK_PKG_SYS_LIBS_RESULT
)
if(NOT SPDK_PKG_LIBS_RESULT EQUAL 0)
    message(FATAL_ERROR "pkg-config failed for spdk_nvme spdk_env_dpdk")
endif()
if(NOT SPDK_PKG_SYS_LIBS_RESULT EQUAL 0)
    message(FATAL_ERROR "pkg-config failed for --static spdk_syslibs")
endif()

separate_arguments(SPDK_PKG_LIBS UNIX_COMMAND "${SPDK_PKG_LIBS_RAW}")
separate_arguments(SPDK_PKG_SYS_LIBS UNIX_COMMAND "${SPDK_PKG_SYS_LIBS_RAW}")

set(SPDK_LIBRARY_DEPENDENCIES 
    -Wl,--whole-archive
    -Wl,-Bstatic
    ${SPDK_PKG_LIBS}
    -Wl,-Bdynamic
    -Wl,--no-whole-archive
    ${SPDK_PKG_SYS_LIBS}
)
