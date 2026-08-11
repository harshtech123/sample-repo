"""Acceptance suite for the kvengine repair task.

Everything here is measured on a clean out-of-tree rebuild of the candidate's
`/app/src`: the verifier compiles those sources together with its own drivers
(in `/tests/harness`, which the agent never sees) using its own flags, so a
tampered build directory, a stale binary, or a doctored CMakeLists.txt cannot
influence the result.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

APP = Path("/app")
SRC = APP / "src"
HARNESS = Path("/tests/harness")
WORK = Path("/tmp/kv_verify")

CXX = ["g++", "-std=c++20", "-pthread", "-Wall"]
BUILD_TIMEOUT = 300
RUN_TIMEOUT = 240

# A repaired tree makes no blocking-lock calls at all. The small allowance
# covers incidental locking inside the C++ runtime rather than the data path; a
# mutex-guarded queue or slab pool makes one call per operation, i.e. hundreds
# of thousands.
MAX_BLOCKING_LOCK_CALLS = 32


def _run(cmd, timeout, env=None):
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    return subprocess.run(
        cmd, capture_output=True, text=True, timeout=timeout, env=full_env, cwd=str(WORK)
    )


def _compile(driver: str, out: str, extra: list[str]) -> subprocess.CompletedProcess:
    sources = sorted(str(p) for p in SRC.glob("*.cpp"))
    cmd = CXX + extra + ["-I", str(SRC)] + sources + [str(HARNESS / driver), "-o", str(WORK / out)]
    return _run(cmd, BUILD_TIMEOUT)


TSAN_START_ATTEMPTS = 250


def _tsan_run_is_usable(proc) -> bool:
    """True when the sanitizer runtime got past start-up on this exec.

    The runtime needs the process image to land inside the address ranges it
    reserves for shadow memory. On hosts with high mmap randomisation the loader
    often places the shared libraries elsewhere, and the runtime then either
    prints "unexpected memory mapping" or dies on a signal before reaching main.
    Both are per-exec dice rolls that say nothing about the code under test. A
    run is usable only if it reported a race (halt_on_error stops it there) or
    ran the workload to completion and printed its summary.
    """
    if "WARNING: ThreadSanitizer" in proc.stderr:
        return True
    return proc.stdout.strip().startswith("{")


def _run_instrumented(binary: str):
    """Run a ThreadSanitizer binary, retrying past address-space start-up failures."""
    env = {"TSAN_OPTIONS": "halt_on_error=1 exitcode=66"}
    proc = None
    for _ in range(TSAN_START_ATTEMPTS):
        proc = _run([str(WORK / binary)], RUN_TIMEOUT, env)
        if _tsan_run_is_usable(proc):
            return proc
    return proc


@pytest.fixture(scope="session")
def build():
    """Compile every verifier artifact once from the candidate's sources."""
    if WORK.exists():
        shutil.rmtree(WORK)
    WORK.mkdir(parents=True)
    results = {
        "functional": _compile("functional_test.cpp", "functional", ["-O2", "-g"]),
        "layout": _compile("layout_probe.cpp", "layout_probe", ["-O2"]),
        "race": _compile("tsan_driver.cpp", "race_driver", ["-O2", "-g"]),
        "race_tsan": _compile(
            "tsan_driver.cpp", "race_driver_tsan", ["-O1", "-g", "-fsanitize=thread"]
        ),
    }
    results["lock_counter"] = _run(
        ["gcc", "-shared", "-fPIC", "-O2", str(HARNESS / "lock_counter.c"),
         "-o", str(WORK / "lock_counter.so"), "-ldl"],
        BUILD_TIMEOUT,
    )
    return results


def test_engine_sources_rebuild_cleanly(build):
    """`/app/src` must still compile out of tree, on its own, against its headers."""
    for name, proc in build.items():
        assert proc.returncode == 0, (
            f"building the verifier's {name} artifact from /app/src failed:\n"
            f"{proc.stderr[-4000:]}"
        )


def test_concurrency_invariants_hold(build):
    """Ring FIFO/exactly-once delivery, slab ownership, record integrity, drain accounting."""
    proc = _run([str(WORK / "functional")], RUN_TIMEOUT)
    assert proc.returncode == 0, (
        f"the concurrency invariant suite failed:\n{proc.stderr[-6000:]}"
    )
    summary = json.loads(proc.stdout.strip().splitlines()[-1])
    assert summary["failed"] == 0, f"failing invariants: {summary['failures']}"
    assert summary["passed"] >= 25, f"suite did not run to completion: {summary}"


def test_no_data_races_under_thread_sanitizer(build):
    """A 100k-operation concurrent workload must report zero data races."""
    proc = _run_instrumented("race_driver_tsan")
    assert _tsan_run_is_usable(proc), (
        f"the sanitizer runtime never started in {TSAN_START_ATTEMPTS} attempts "
        f"(exit {proc.returncode}); this is an address-space limitation of the "
        f"container, not a verdict on the code:\n{proc.stderr[-2000:]}"
    )
    reports = proc.stderr.count("WARNING: ThreadSanitizer")
    assert reports == 0, (
        f"ThreadSanitizer reported {reports} data race(s):\n{proc.stderr[:6000]}"
    )
    assert proc.returncode == 0, (
        f"instrumented workload exited {proc.returncode}:\n{proc.stderr[-4000:]}"
    )


def test_no_payload_corruption_in_concurrent_workload(build):
    """The same workload must seal every writeback with an intact payload."""
    proc = _run([str(WORK / "race_driver")], RUN_TIMEOUT)
    assert proc.returncode == 0, f"workload failed:\n{proc.stderr[-4000:]}"
    stats = json.loads(proc.stdout.strip().splitlines()[-1])
    assert stats["ops"] == 100000, f"workload did not run the full op budget: {stats}"
    assert stats["evictions"] > 0, f"workload never exercised the eviction path: {stats}"
    assert stats["writebacks"] == stats["evictions"], f"writebacks were lost: {stats}"
    assert stats["crc_errors"] == 0, f"payload corruption observed: {stats}"


def test_hot_counters_are_cache_line_isolated(build):
    """Counters different threads mutate concurrently must not share a cache line.

    Measured on live objects, so it covers counters that only collide once the
    engine composes them, not just ones that collide in a single declaration.
    """
    proc = _run([str(WORK / "layout_probe")], RUN_TIMEOUT)
    assert proc.returncode == 0, f"layout probe failed:\n{proc.stderr[-4000:]}"
    layout = json.loads(proc.stdout.strip().splitlines()[-1])

    pairs = {
        "ring_cursor": "the staging ring's enqueue and dequeue cursors",
        "pool_top": "the slab pool's free and pending stack heads",
        "seq_wal": "the record sequence counter and the WAL's sealed-record counter",
        "seq_reclaimed": "the record sequence counter and the reclamation total",
        "wal_reclaimed": "the WAL's sealed-record counter and the reclamation total",
        "pending_nodes": (
            "the slab pool's writeback stack head and the node array pointer it "
            "is followed by (read on every pool operation)"
        ),
        "reclaimed_config": (
            "the reclamation total and the engine configuration it is followed by "
            "(read on every worker iteration)"
        ),
    }
    for key, what in pairs.items():
        assert layout[f"{key}_same_line"] == 0 and layout[f"{key}_gap"] >= 64, (
            f"{what} still land in one 64-byte cache line "
            f"(gap {layout[f'{key}_gap']} bytes): {layout}"
        )


def test_workload_takes_no_blocking_locks(build):
    """The data path must stay non-blocking: no mutex, condvar, rwlock or spinlock calls."""
    count_file = WORK / "lock_count.txt"
    if count_file.exists():
        count_file.unlink()
    proc = _run(
        [str(WORK / "race_driver")],
        RUN_TIMEOUT,
        {
            "LD_PRELOAD": str(WORK / "lock_counter.so"),
            "KV_LOCK_COUNT_FILE": str(count_file),
        },
    )
    assert proc.returncode == 0, f"instrumented workload failed:\n{proc.stderr[-4000:]}"
    assert count_file.exists(), "the lock counter produced no report"
    calls = int(count_file.read_text().strip())
    assert calls <= MAX_BLOCKING_LOCK_CALLS, (
        f"the workload made {calls} blocking-lock calls; the engine's queue and "
        "slab pool are required to stay non-blocking"
    )


def test_rebuilt_engine_binary_runs_the_workload():
    """`/app/bin/kv_engine` must exist and run a stress pass with zero crc_errors."""
    binary = APP / "bin" / "kv_engine"
    assert binary.is_file() and os.access(binary, os.X_OK), f"{binary} is missing"
    proc = subprocess.run(
        [str(binary), "--mode=stress", "--threads=4", "--reapers=2", "--seconds=2"],
        capture_output=True, text=True, timeout=RUN_TIMEOUT,
    )
    assert proc.returncode == 0, f"kv_engine exited {proc.returncode}:\n{proc.stderr[-4000:]}"
    line = proc.stdout.strip().splitlines()[-1]
    assert re.match(r"^\{.*\}$", line), f"expected a JSON metrics object, got: {line[:200]}"
    metrics = json.loads(line)
    assert metrics["ops"] > 0, f"the driver reported no work: {metrics}"
    assert metrics["crc_errors"] == 0, f"payload corruption observed: {metrics}"
