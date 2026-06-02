#!/bin/bash

outputdir="output"

iosizes=("4096")
queue_depths=("1" "16" "32")
tridstr="trtype:rdma adrfam:IPv4 traddr:188.188.75.100 trsvcid:4420 subnqn:nqn.2024-12.io.spdk:1"
test_time="180"

check_dir() {
  dir_path=$1
  if [ -d "${dir_path}" ]; then
    rm -rf "${dir_path:?}"/*
  else
    mkdir -p "${dir_path}"
  fi
}

check_dir ${outputdir}

for iosize in "${iosizes[@]}"; do
  for queue_depth in "${queue_depths[@]}"; do
    # perf
    echo "------||||||  [perf] queue ${queue_depth}, size {iosize}, wirte  ||||||------"
    spdk_nvme_perf -r "${tridstr}" -q "${queue_depth}" -o "${iosize}" -w write -t "${test_time}" -c 0x1
    # nof engine
    echo "------||||||  [nof engine] queue ${queue_depth}, size {iosize}, wirte  ||||||------"
    ./build/nof_client_test -q "${queue_depth}" -o "${iosize}" -w write -t "${test_time}" -c 0x1
  done
done