// Developer smoke tests for the engine. Not the acceptance suite: these only
// check that the data structures still behave, so a change can be sanity
// checked quickly.
//
//   kv_selftest            -> runs every case, exits non-zero on failure
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <set>
#include <thread>
#include <vector>

#include "crc64.hpp"
#include "eviction_freelist.hpp"
#include "kv_engine.hpp"
#include "ring_buffer.hpp"

namespace {

int failures = 0;

void check(bool ok, const char* what) {
  std::printf("%-46s %s\n", what, ok ? "ok" : "FAILED");
  if (!ok) ++failures;
}

void test_ring_fifo() {
  kv::RingBuffer ring(64);
  kv::ThreadMetrics m;
  bool ordered = true;
  for (std::uint32_t i = 0; i < 32; ++i) ordered &= ring.push(i, m);
  for (std::uint32_t i = 0; i < 32; ++i) {
    std::uint32_t v = 0;
    ordered &= ring.pop(v, m) && v == i;
  }
  std::uint32_t v = 0;
  ordered &= !ring.pop(v, m);
  check(ordered, "ring: single threaded FIFO order");
}

void test_ring_backpressure() {
  kv::RingBuffer ring(64);
  kv::ThreadMetrics m;
  std::uint32_t accepted = 0;
  for (std::uint32_t i = 0; i < 128; ++i) {
    if (ring.push(i, m)) ++accepted;
  }
  check(accepted > 0 && accepted < 64, "ring: refuses past the watermark");
}

void test_ring_conservation() {
  kv::RingBuffer ring(256);
  const int producers = 2;
  const int consumers = 2;
  const std::uint32_t per_producer = 20000;
  std::vector<kv::ThreadMetrics> metrics(producers + consumers);
  std::vector<std::vector<std::uint32_t>> got(consumers);
  std::atomic<std::uint32_t> produced{0};
  std::vector<std::thread> ts;
  for (int p = 0; p < producers; ++p) {
    ts.emplace_back([&, p] {
      for (std::uint32_t i = 0; i < per_producer; ++i) {
        const std::uint32_t v = static_cast<std::uint32_t>(p) * per_producer + i;
        while (!ring.push(v, metrics[p])) {
        }
        produced.fetch_add(1, std::memory_order_release);
      }
    });
  }
  for (int c = 0; c < consumers; ++c) {
    ts.emplace_back([&, c] {
      const std::uint32_t want = per_producer * producers / consumers;
      for (std::uint32_t i = 0; i < want; ++i) {
        std::uint32_t v = 0;
        while (!ring.pop(v, metrics[producers + c])) {
        }
        got[c].push_back(v);
      }
    });
  }
  for (std::thread& t : ts) t.join();
  std::set<std::uint32_t> seen;
  std::size_t count = 0;
  for (const std::vector<std::uint32_t>& g : got) {
    count += g.size();
    for (std::uint32_t v : g) seen.insert(v);
  }
  check(count == per_producer * producers && seen.size() == count,
        "ring: every value delivered exactly once");
}

void test_freelist_ownership() {
  kv::EvictionFreelist pool(64);
  kv::ThreadMetrics m;
  check(pool.free_count() == 64, "freelist: starts with every node free");

  std::vector<std::uint32_t> held;
  for (;;) {
    const std::uint32_t idx = pool.acquire(m);
    if (idx == kv::kInvalidIndex) break;
    held.push_back(idx);
  }
  std::set<std::uint32_t> unique(held.begin(), held.end());
  check(held.size() == 64 && unique.size() == 64, "freelist: hands out each node once");

  for (std::uint32_t idx : held) pool.publish(idx, m);
  check(pool.pending_count() == 64, "freelist: publishes to the pending stack");
  for (;;) {
    const std::uint32_t idx = pool.consume(m);
    if (idx == kv::kInvalidIndex) break;
    pool.release(idx, m);
  }
  check(pool.free_count() == 64 && pool.pending_count() == 0,
        "freelist: every node returns to the pool");
}

void test_engine_roundtrip() {
  kv::EngineConfig cfg;
  cfg.shard_count = 2;
  cfg.slots_per_shard = 1024;
  cfg.pool_nodes = 128;
  cfg.queue_capacity = 128;
  kv::Engine engine(cfg);
  kv::ThreadMetrics m;

  for (std::uint64_t i = 1; i <= 200; ++i) {
    engine.write_key(kv::mix64(i) | 1ULL, m);
    engine.drain_one(m);
  }
  engine.drain_queue(m);
  engine.drain_pending(m);

  std::uint32_t found = 0;
  for (std::uint64_t i = 1; i <= 200; ++i) {
    if (engine.read_key(kv::mix64(i) | 1ULL, m)) ++found;
  }
  check(found >= 190, "engine: written keys are readable");
  check(m.crc_errors == 0, "engine: no checksum errors in a serial run");
  check(engine.pool().free_count() == cfg.pool_nodes, "engine: slab pool balances after drain");
}

void test_engine_concurrent() {
  kv::EngineConfig cfg;
  cfg.scan_interval = 0;
  kv::Engine engine(cfg);
  const std::uint32_t workers = 4;
  const std::uint32_t reapers = 2;
  std::vector<kv::ThreadMetrics> metrics(workers + reapers);
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  for (std::uint32_t t = 0; t < workers; ++t) {
    ts.emplace_back([&, t] { engine.worker_loop(t, 20000, stop, metrics[t]); });
  }
  for (std::uint32_t r = 0; r < reapers; ++r) {
    ts.emplace_back([&, r] { engine.reaper_loop(stop, metrics[workers + r]); });
  }
  for (std::uint32_t t = 0; t < workers; ++t) ts[t].join();
  stop.store(true, std::memory_order_relaxed);
  for (std::size_t i = workers; i < ts.size(); ++i) ts[i].join();

  kv::ThreadMetrics tail;
  engine.drain_queue(tail);
  engine.drain_pending(tail);

  std::uint64_t crc_errors = tail.crc_errors;
  std::uint64_t ops = 0;
  for (const kv::ThreadMetrics& m : metrics) {
    crc_errors += m.crc_errors;
    ops += m.ops;
  }
  check(ops >= workers * 20000, "engine: concurrent run issues every operation");
  check(crc_errors == 0, "engine: no checksum errors in a concurrent run");
  check(engine.pool().free_count() == cfg.pool_nodes,
        "engine: slab pool balances after a concurrent run");
}

}  // namespace

int main() {
  test_ring_fifo();
  test_ring_backpressure();
  test_ring_conservation();
  test_freelist_ownership();
  test_engine_roundtrip();
  test_engine_concurrent();
  std::printf("%s (%d failure(s))\n", failures == 0 ? "PASS" : "FAIL", failures);
  return failures == 0 ? 0 : 1;
}
