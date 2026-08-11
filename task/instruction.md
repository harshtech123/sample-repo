`/app` holds `kvengine`, a shard-partitioned key/value engine with a lock-free
staging path (C++20, CMake). `/app/README.md` describes the modules and the data
path. `cmake -S /app -B /app/build -DCMAKE_BUILD_TYPE=Release && cmake --build
/app/build -j4` rebuilds `/app/bin/kv_engine` (workload driver, JSON
metrics on stdout) and `/app/bin/kv_selftest` (developer smoke tests).

Two defects are open against this build.

The first is a scalability defect. Run
`/app/bin/kv_engine --mode=stress --threads=4 --reapers=2 --seconds=5`: `p99_ns`
and `p999_ns` come out orders of magnitude above the per-operation work the
engine actually does, and `atomic_cas_retries` comes back larger than the number
of successful queue operations it took to get there. Both get worse as workers
are added.

The second is a correctness defect. QA runs the same source on aarch64 build
hosts and sees intermittent non-zero `crc_errors` on records that reach the WAL —
roughly one per ten million writebacks. It has never once reproduced on x86-64,
at any thread count, with any build. Assume their report is accurate.

Repair both defects in `/app/src`, and rebuild `/app/bin/kv_engine` from the
repaired tree. Keep the algorithms non-blocking and keep the observable
behaviour of the engine (delivery semantics, eviction policy, record format)
unchanged. Do not weaken the checks that make corruption observable: the record
CRC and the WAL's verification of it must keep rejecting exactly what they reject
now.

A verifier compiles every `/app/src/*.cpp` out of tree together with its own
drivers, which `#include` the `/app/src` headers. Existing public type names,
member names, and function signatures in those headers must stay
source-compatible; you may add to them.

Acceptance, all measured on a clean out-of-tree rebuild of `/app/src`:

- the rebuild succeeds;
- the engine's concurrency invariants still hold: FIFO order and exactly-once
  delivery through the staging ring, exclusive slab-node ownership, every
  eviction reaching a reaper and being sealed into the WAL, and every slab node
  recovered once the engine is drained;
- a 100,000-operation concurrent workload is free of data races under the C++
  memory model (the verifier checks this with a race detector that does not
  model standalone `std::atomic_thread_fence` and warns when it meets one);
- that workload reports zero `crc_errors`;
- every counter that more than one thread mutates satisfies the isolation rule
  `/app/README.md` documents for shared mutable state;
- the workload completes without a single blocking-lock call — no
  `pthread_mutex_*`, `pthread_cond_wait`, `pthread_rwlock_*` or
  `pthread_spin_lock`;
- `/app/bin/kv_engine --mode=stress --seconds=2` runs to completion and reports
  zero `crc_errors`.
