# rocksdb-nofdb Migration Manifest

Date: 2026-06-02

## Initial Import

The initial source tree was imported from:

```text
/Users/baoliang/workspace/nofdb_legacy/rocksdb
```

This is a whole-fork import, not a `db/nofdb/`-only import.

## Why This Is a Whole RocksDB Fork

NoFDB storage is conceptually NoFDB core, but the current implementation is
mechanically part of a modified RocksDB fork.

Required fork-level changes include:

- `include/rocksdb/options.h`
  - adds `use_nofdb_impl`, `nofdb_thread_num`, `wal_buffer_size`, `whoami`,
    `is_degraded_service`, and `whoami_of_current_process` under
    `NOFDB_PLUGIN_ENABLED`;
- `db/impl_change/impl_change.cc`
  - routes `DB::Open(...)` and `DestroyDB(...)` to `NoFDBImpl` when NoFDB is
    enabled;
- `CMakeLists.txt`
  - enables `NOFDB_PLUGIN`, defines `NOFDB_SOURCES`, compiles `db/nofdb/*` into
    RocksDB static/shared libraries, and links NoFDB-specific dependencies;
- `db/db_impl/db_impl_open.cc`
  - carries NoFDB include/entry integration traces and must be audited against
    upstream before any cleanup.

## NoFDB Storage Tree

Main NoFDB implementation paths:

- `db/nofdb/impl/`: `NoFDBImpl`, client operations, recovery, flush and
  compaction scheduling, diagnostics;
- `db/nofdb/io/`: SPDK/NVMe-oF client, initiator, connection manager, and I/O
  operation wrappers;
- `db/nofdb/wal/`: WAL manager, committer, and RDMA-backed distributed buffer;
- `db/nofdb/space/`: block logs, LBA allocation, and SPDK direct I/O helpers;
- `db/nofdb/meta/`: manifest and recovery metadata;
- `db/nofdb/table/`: SSTable, table cache, index cache, global index cache,
  flatmap/hotpoint cache, and iterators;
- `db/nofdb/index/`: version/edit/version-set/compaction metadata;
- `db/nofdb/memtable/`: NoFDB memtable glue;
- `db/nofdb/tests/` and `nofdb_test/`: storage smoke/unit tests.

## Boundary Decision

Do not move `db/nofdb/` into NoFDB main repository `src/` in the initial
migration.

The code currently depends on RocksDB internal headers such as `db/dbformat.h`,
`db/write_batch_internal.h`, `db/memtable.h`, `db/column_family.h`,
`table/internal_iterator.h`, `options/cf_options.h`, `util/coding*.h`, and
`port/port.h`. Moving only `db/nofdb/` to `src/` would make this submodule
depend on parent-repository source files and would break independent builds.

Future extraction should first reduce the RocksDB patch surface to a clear
adapter or factory hook, then make NoFDB storage a standalone library.
