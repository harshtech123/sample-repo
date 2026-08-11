#!/usr/bin/env python3
"""Reference repair for the two defects in /app/src.

Defect 1 - two counters that only collide once the engine composes them.
    The layout convention in /app/README.md says shared mutable state gets its
    own cache line, and every declaration in the tree appears to honour it. Two
    pairs do not, and only one of them is visible in a single file:

      * kv::RingBuffer aligns head_ but lets tail_ follow eight bytes behind, so
        producers and consumers fight over one line. This one is apparent from
        the member declarations.

      * Two more counters are aligned but not isolated: alignment only fixes
        where a field starts, and pending_top_ and reclaimed_bytes_ each hand
        the remaining 56 bytes of their line to the field declared after them -
        the slab pool's node pointer and the engine configuration, both read on
        every operation. Writes to the counter evict them from every other
        core's cache. Adding alignas to these two changes nothing at all.

      * kv::Engine aligns seq_ - and then declares the WalWriter sub-object
        immediately after it. WalWriter's sealed_ counter carries no alignment
        of its own, so it lands eight bytes into the line seq_ just claimed.
        Writers bump seq_ on every write and reapers bump sealed_ on every
        writeback, so the two hottest counters in the engine ping-pong one line
        between the worker and reaper threads. Nothing in ring_buffer.hpp,
        wal_writer.hpp or kv_engine.hpp looks wrong on its own; the collision
        exists only in the composed object, and the only way to see it is to
        measure real offsets rather than read declarations.

    Repairing the first and stopping is the trap: the sanitizer stays clean, the
    self tests stay green and the stress run looks healthy, because false
    sharing has no functional signature at all.

Defect 2 - a publishing CAS that acquires instead of releasing.
    Of the four slab-stack operations, three are right. Both pops
    (acquire()/consume()) use an acquire load and an acquire CAS; release()
    hands a node back with acq_rel. publish() is the outlier: its CAS carries
    memory_order_acquire on success, which orders nothing the publisher wrote
    before it. A drainer seals a writeback record into the node and publishes
    it; with no release on that CAS there is no happens-before edge to the
    reaper that pops the index and reads the record. Grepping for relaxed finds
    nothing - the wrong ordering is not relaxed, it is the wrong half of
    acq_rel, one token away from its correct neighbour.

The script applies exactly those five edits, rebuilds, and re-checks the tree.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

APP = pathlib.Path("/app")
SRC = APP / "src"

# (file, old, new, description)
PATCHES = [
    (
        SRC / "ring_buffer.hpp",
        """  alignas(kCacheLineBytes) std::atomic<std::uint64_t> head_;
  std::atomic<std::uint64_t> tail_;""",
        """  alignas(kCacheLineBytes) std::atomic<std::uint64_t> head_;
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> tail_;""",
        "ring_buffer: give tail_ its own cache line as well as head_",
    ),
    (
        SRC / "wal_writer.hpp",
        """  // Count of records sealed into the log.
  std::atomic<std::uint64_t> sealed_;""",
        """  // Count of records sealed into the log. Aligned here rather than left to
  // the owner: whatever object this one is embedded in, the counter must not
  // land on a line another thread is writing.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> sealed_;""",
        "wal_writer: stop sealed_ sharing the owner's line",
    ),
    (
        SRC / "eviction_freelist.hpp",
        """  alignas(kCacheLineBytes) std::atomic<std::uint64_t> pending_top_;

  // Node array and its length, read on every pool operation. Public for the
  // same reason as the stack heads.
  SlabNode* nodes_;""",
        """  alignas(kCacheLineBytes) std::atomic<std::uint64_t> pending_top_;
  // The rest of pending_top_'s line belongs to pending_top_: nodes_ is read on
  // every pool operation and must not be evicted by writes to the stack head.
  char pending_top_pad_[kCacheLineBytes - sizeof(std::atomic<std::uint64_t>)];

  // Node array and its length, read on every pool operation. Public for the
  // same reason as the stack heads.
  SlabNode* nodes_;""",
        "eviction_freelist: keep nodes_ out of pending_top_'s cache line",
    ),
    (
        SRC / "kv_engine.hpp",
        """  // Pool-wide reclamation total, on its own line.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> reclaimed_bytes_;""",
        """  // Pool-wide reclamation total, on its own line - all of it, so that the
  // configuration that follows is not evicted every time a pass is charged.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> reclaimed_bytes_;
  char reclaimed_bytes_pad_[kCacheLineBytes - sizeof(std::atomic<std::uint64_t>)];""",
        "kv_engine: keep the config out of reclaimed_bytes_'s cache line",
    ),
    (
        SRC / "eviction_freelist.cpp",
        """    if (pending_top_.compare_exchange_weak(cur, desired, std::memory_order_acquire,
                                           std::memory_order_relaxed)) {
      return;
    }""",
        """    if (pending_top_.compare_exchange_weak(cur, desired, std::memory_order_release,
                                           std::memory_order_relaxed)) {
      return;
    }""",
        "eviction_freelist: publish the writeback record with release ordering",
    ),
]


def apply_patches() -> None:
    for path, old, new, what in PATCHES:
        text = path.read_text()
        if new in text:
            print(f"[skip] {what}")
            continue
        if text.count(old) != 1:
            sys.exit(f"[fail] {what}: expected exactly one match in {path}, "
                     f"found {text.count(old)}")
        path.write_text(text.replace(old, new, 1))
        print(f"[ok]   {what}")


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess:
    print("+ " + " ".join(cmd), flush=True)
    return subprocess.run(cmd, check=True, **kwargs)


def rebuild() -> None:
    run(["cmake", "-S", str(APP), "-B", str(APP / "build"), "-DCMAKE_BUILD_TYPE=Release"],
        stdout=subprocess.DEVNULL)
    run(["cmake", "--build", str(APP / "build"), "-j", "4"], stdout=subprocess.DEVNULL)


def verify() -> None:
    """Re-run the checks the repair is supposed to satisfy."""
    run([str(APP / "bin" / "kv_selftest")])
    run([str(APP / "bin" / "kv_engine"), "--mode=stress", "--threads=4", "--reapers=2",
         "--seconds=2"])

    # Race detector run over the repaired tree.
    tsan_build = pathlib.Path("/tmp/kv_tsan_build")
    run(["cmake", "-S", str(APP), "-B", str(tsan_build), "-DCMAKE_BUILD_TYPE=Release",
         "-DKV_SANITIZE=thread"], stdout=subprocess.DEVNULL)
    run(["cmake", "--build", str(tsan_build), "-j", "4"], stdout=subprocess.DEVNULL)
    # The sanitizer runtime aborts or dies on a signal at start-up when the
    # loader places the process image outside the ranges it reserves; that is a
    # per-exec dice roll on hosts with high mmap randomisation, so retry.
    env = dict(os.environ, TSAN_OPTIONS="halt_on_error=1 exitcode=66")
    for _ in range(250):
        proc = subprocess.run(
            [str(tsan_build / "kv_selftest")], capture_output=True, text=True, env=env
        )
        # A run is usable only if it reached the test body or reported a race;
        # otherwise the runtime died at start-up and the exec is retried.
        if "WARNING: ThreadSanitizer" in proc.stderr or "PASS" in proc.stdout:
            break
    else:
        sys.exit("[fail] the sanitizer runtime never started")
    races = proc.stderr.count("WARNING: ThreadSanitizer")
    print(f"thread sanitizer reports: {races}")
    if races != 0 or proc.returncode != 0:
        print(proc.stderr[:4000])
        sys.exit("[fail] repaired tree still races")


def main() -> int:
    apply_patches()
    rebuild()
    verify()
    print("repair complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
