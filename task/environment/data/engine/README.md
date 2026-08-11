# kvengine

A shard-partitioned key/value engine with a lock-free staging path. It is the
storage core of a larger cache service; this tree contains the engine, a
workload driver, and developer smoke tests.

## Build

```
cmake -S /app -B /app/build -DCMAKE_BUILD_TYPE=Release
cmake --build /app/build -j4
```

Binaries land in `/app/bin`. `-DKV_SANITIZE=thread` (or `address`) builds an
instrumented variant; sanitizer builds stay inside their own build directory and
do not overwrite `/app/bin`.

Known environment wart: on hosts with high mmap randomisation a sanitizer binary
often fails to start, either printing `FATAL: ThreadSanitizer: unexpected memory
mapping` or dying on a signal before it reaches `main`. It is a per-exec dice
roll — re-run the binary until it starts. It says nothing about the code under
test, and a run that reaches `main` is as trustworthy as any other.

## Running

```
/app/bin/kv_engine --mode=stress --threads=4 --reapers=2 --seconds=5
/app/bin/kv_engine --mode=queue --threads=4 --ops=1000000
/app/bin/kv_selftest
```

`--mode=stress` runs the mixed Zipfian workload (80% reads by default) and
prints a JSON metrics object: throughput, latency quantiles, checksum errors,
CAS retry counts, eviction and writeback counters. `--mode=queue` drives the
staging ring on its own. `--json=<path>` also writes the object to a file.
`--scan-interval=0` disables the expiry scanner.

## Data path

A write claims a slab node from the pool, fills a record, and stages the node's
index on the write-ahead ring. Every worker also drains the ring: it applies
staged records to its shard index and, when a shard passes its watermark, evicts
a resident record by rewriting the node it already owns as a writeback record
and publishing it to the eviction stack. Reaper threads consume published
writebacks, verify them, and seal them into the WAL, then return the node to the
pool.

A slab node is owned by exactly one thread at every point on that path. Record
payloads carry a CRC-64 over the bytes that precede it, so a consumer that
observes a record in a partially published state can detect it.

## Modules

| File | Role |
| --- | --- |
| `src/kv_types.hpp` | record layout, cache line constant, value derivation |
| `src/crc64.{hpp,cpp}` | CRC-64/XZ over record bytes |
| `src/rng.hpp` | SplitMix64 and the Zipfian key generator |
| `src/metrics.hpp` | per-thread counters and the latency histogram |
| `src/ring_buffer.hpp` | bounded MPMC index queue (the staging ring) |
| `src/eviction_freelist.{hpp,cpp}` | slab node pool and the eviction writeback stack |
| `src/shard_table.{hpp,cpp}` | open-addressing index for one shard |
| `src/slab_scanner.{hpp,cpp}` | per-worker expiry compaction pass |
| `src/wal_writer.{hpp,cpp}` | writeback sink, re-verifies record integrity |
| `src/kv_engine.{hpp,cpp}` | worker and reaper loops, eviction policy |
| `bench/stress_harness.cpp` | workload driver |
| `selftest/selftest_main.cpp` | developer smoke tests |

## Conventions

* Mutable state reachable from more than one thread gets a cache line to
  itself — the whole `kv::kCacheLineBytes` of it, in whatever object ends up
  containing it. Aligning such a field is half the job: the bytes that follow it
  inside its line must not hold anything the hot path reads or writes either, or
  the writes to the counter keep knocking that data out of every other core's
  cache. Thread-private state — per-thread metrics, the per-worker slab region,
  generators — is not shared and needs no isolation.
* The staging ring and the slab pool are non-blocking. No part of the data path
  takes a mutex, a condition variable, or a spinlock.
* Counters that exist only for reporting are relaxed atomics or plain
  thread-private fields; they never carry synchronisation.
* Out-of-tree tooling compiles against these headers, so public names and
  signatures are part of the interface.
