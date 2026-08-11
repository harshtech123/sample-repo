// Acceptance suite for the KV engine, compiled against the candidate tree.
//
// Every case is deterministic: fixed seeds, fixed operation counts, and
// conservation invariants that hold no matter how the threads interleave.
// Emits a JSON summary on stdout and exits non-zero when a case fails.
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "crc64.hpp"
#include "eviction_freelist.hpp"
#include "kv_engine.hpp"
#include "kv_types.hpp"
#include "metrics.hpp"
#include "ring_buffer.hpp"
#include "wal_writer.hpp"

namespace {

std::vector<std::string> failed;
std::vector<std::string> passed;

void check(bool ok, const char* name) {
  if (ok) {
    passed.push_back(name);
  } else {
    failed.push_back(name);
  }
  std::fprintf(stderr, "%-52s %s\n", name, ok ? "ok" : "FAILED");
}

// ---------------------------------------------------------------- ring buffer

void ring_fifo_order() {
  kv::RingBuffer ring(64);
  kv::ThreadMetrics m;
  bool ok = true;
  for (std::uint32_t i = 0; i < 32; ++i) ok = ok && ring.push(i, m);
  for (std::uint32_t i = 0; i < 32; ++i) {
    std::uint32_t v = 0xffffffffu;
    ok = ok && ring.pop(v, m) && v == i;
  }
  std::uint32_t v = 0;
  ok = ok && !ring.pop(v, m);
  check(ok, "ring: FIFO order preserved");
}

void ring_bounded() {
  kv::RingBuffer ring(64);
  kv::ThreadMetrics m;
  std::uint32_t accepted = 0;
  for (std::uint32_t i = 0; i < 4096; ++i) {
    if (ring.push(i, m)) ++accepted;
  }
  check(accepted > 0 && accepted <= 64, "ring: never accepts past capacity");
}

void ring_conservation() {
  const std::uint32_t producers = 2;
  const std::uint32_t consumers = 2;
  const std::uint32_t per_producer = 50000;
  kv::RingBuffer ring(512);
  std::vector<kv::ThreadMetrics> metrics(producers + consumers);
  std::vector<std::vector<std::uint32_t>> received(consumers);
  std::vector<std::thread> ts;
  for (std::uint32_t p = 0; p < producers; ++p) {
    ts.emplace_back([&, p] {
      for (std::uint32_t i = 0; i < per_producer; ++i) {
        while (!ring.push(p * per_producer + i, metrics[p])) {
        }
      }
    });
  }
  for (std::uint32_t c = 0; c < consumers; ++c) {
    ts.emplace_back([&, c] {
      const std::uint32_t want = per_producer * producers / consumers;
      received[c].reserve(want);
      for (std::uint32_t i = 0; i < want; ++i) {
        std::uint32_t v = 0;
        while (!ring.pop(v, metrics[producers + c])) {
        }
        received[c].push_back(v);
      }
    });
  }
  for (std::thread& t : ts) t.join();

  std::set<std::uint32_t> seen;
  std::size_t total = 0;
  for (const std::vector<std::uint32_t>& r : received) {
    total += r.size();
    for (std::uint32_t v : r) seen.insert(v);
  }
  check(total == static_cast<std::size_t>(per_producer) * producers && seen.size() == total,
        "ring: every value delivered exactly once (MPMC)");
  check(ring.size() == 0, "ring: drains empty once every value is taken");
}

void ring_fifo_across_wrap() {
  // The instruction requires FIFO order through the staging ring; the ring is
  // bounded, so ordering has to survive the index wrapping many times over.
  kv::RingBuffer ring(64);
  kv::ThreadMetrics m;
  bool ok = true;
  std::uint32_t expected = 0;
  for (std::uint32_t round = 0; round < 200; ++round) {
    for (std::uint32_t i = 0; i < 16; ++i) ok = ok && ring.push(round * 16 + i, m);
    for (std::uint32_t i = 0; i < 16; ++i) {
      std::uint32_t v = 0xffffffffu;
      ok = ok && ring.pop(v, m) && v == expected;
      ++expected;
    }
  }
  check(ok && expected == 3200, "ring: FIFO order survives wrapping the index");
}

// ------------------------------------------------------------------ freelist

void freelist_exclusive_ownership() {
  const std::uint32_t nodes = 256;
  const std::uint32_t threads = 4;
  const std::uint32_t rounds = 20000;
  kv::EvictionFreelist pool(nodes);
  std::vector<std::atomic<bool>> held(nodes);
  for (std::uint32_t i = 0; i < nodes; ++i) held[i].store(false, std::memory_order_relaxed);
  std::atomic<std::uint64_t> double_owned{0};
  std::vector<kv::ThreadMetrics> metrics(threads);
  std::vector<std::thread> ts;
  for (std::uint32_t t = 0; t < threads; ++t) {
    ts.emplace_back([&, t] {
      for (std::uint32_t i = 0; i < rounds; ++i) {
        const std::uint32_t idx = pool.acquire(metrics[t]);
        if (idx == kv::kInvalidIndex) continue;
        if (held[idx].exchange(true, std::memory_order_acq_rel)) {
          double_owned.fetch_add(1, std::memory_order_relaxed);
        }
        // Route half the nodes through the writeback stack.
        held[idx].store(false, std::memory_order_release);
        if ((i & 1) == 0) {
          pool.publish(idx, metrics[t]);
          const std::uint32_t back = pool.consume(metrics[t]);
          if (back != kv::kInvalidIndex) pool.release(back, metrics[t]);
        } else {
          pool.release(idx, metrics[t]);
        }
      }
    });
  }
  for (std::thread& t : ts) t.join();

  kv::ThreadMetrics m;
  for (;;) {
    const std::uint32_t idx = pool.consume(m);
    if (idx == kv::kInvalidIndex) break;
    pool.release(idx, m);
  }
  check(double_owned.load() == 0, "freelist: a node is never owned twice at once");
  check(pool.free_count() == nodes, "freelist: every node is recovered");
  check(pool.pending_count() == 0, "freelist: writeback stack drains empty");
}

// ----------------------------------------------------------------- integrity

void record_format_unchanged() {
  // The instruction requires the record format to stay as it is: consumers
  // checksum the bytes before `crc`, so both the field offsets and the span
  // the checksum covers are part of the on-the-wire contract.
  check(sizeof(kv::RecordPayload) == 72, "record: payload is still 72 bytes");
  check(kv::kRecordCrcSpan == 64, "record: checksum still covers 64 bytes");
  check(kv::kValueBytes == 40, "record: value is still 40 bytes");
  check(offsetof(kv::RecordPayload, key) == 0 && offsetof(kv::RecordPayload, seq) == 8 &&
            offsetof(kv::RecordPayload, value_len) == 16 &&
            offsetof(kv::RecordPayload, kind) == 20 &&
            offsetof(kv::RecordPayload, value) == 24 &&
            offsetof(kv::RecordPayload, crc) == 64,
        "record: field offsets are unchanged");
}

void wal_still_detects_corruption() {
  kv::WalWriter wal;
  kv::ThreadMetrics m;

  kv::RecordPayload record{};
  record.key = 0x0123456789abcdefULL;
  record.seq = 41;
  record.value_len = static_cast<std::uint32_t>(kv::kValueBytes);
  record.kind = kv::kKindWriteback;
  kv::fill_value(record.value, record.key, record.seq);
  record.crc = kv::crc64(&record, kv::kRecordCrcSpan);
  check(wal.append(record, m) && m.crc_errors == 0, "wal: accepts an intact record");

  kv::RecordPayload torn = record;
  torn.value[7] ^= 0xffu;  // payload changed, checksum left stale
  check(!wal.append(torn, m) && m.crc_errors == 1, "wal: rejects a stale payload");

  kv::RecordPayload relabelled = record;
  relabelled.seq = 42;  // header changed, checksum left stale
  check(!wal.append(relabelled, m) && m.crc_errors == 2, "wal: rejects a stale header");
}

// -------------------------------------------------------------------- engine

void engine_serial_roundtrip() {
  kv::EngineConfig cfg;
  cfg.shard_count = 4;
  cfg.slots_per_shard = 2048;
  cfg.pool_nodes = 256;
  cfg.queue_capacity = 256;
  cfg.scan_interval = 0;
  kv::Engine engine(cfg);
  kv::ThreadMetrics m;

  const std::uint64_t count = 500;
  for (std::uint64_t i = 1; i <= count; ++i) {
    engine.write_key(kv::mix64(i) | 1ULL, m);
    engine.drain_one(m);
  }
  engine.drain_queue(m);
  engine.drain_pending(m);

  std::uint64_t found = 0;
  for (std::uint64_t i = 1; i <= count; ++i) {
    if (engine.read_key(kv::mix64(i) | 1ULL, m)) ++found;
  }
  check(found >= (count * 9) / 10, "engine: serially written keys read back");
  check(m.crc_errors == 0, "engine: serial run reports no payload corruption");
  check(engine.pool().free_count() == cfg.pool_nodes, "engine: serial run returns every slab node");
}

void engine_concurrent_integrity() {
  kv::EngineConfig cfg;
  cfg.scan_interval = 0;
  // Small index so the eviction path is exercised heavily within the op budget.
  cfg.shard_count = 4;
  cfg.slots_per_shard = 512;
  kv::Engine engine(cfg);
  const std::uint32_t workers = 4;
  const std::uint32_t reapers = 2;
  const std::uint64_t ops_per_worker = 60000;
  std::vector<kv::ThreadMetrics> metrics(workers + reapers);
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  for (std::uint32_t t = 0; t < workers; ++t) {
    ts.emplace_back([&, t] { engine.worker_loop(t, ops_per_worker, stop, metrics[t]); });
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

  kv::AggregateMetrics agg;
  for (const kv::ThreadMetrics& m : metrics) agg.add(m);
  agg.add(tail);

  check(agg.ops >= workers * ops_per_worker, "engine: concurrent run issues every operation");
  check(agg.crc_errors == 0, "engine: concurrent run reports no payload corruption");
  check(agg.evictions > 1000, "engine: concurrent run actually evicts");
  check(agg.writebacks == agg.evictions, "engine: every eviction reaches a reaper");
  check(engine.wal().sealed() == agg.writebacks, "engine: every writeback is sealed into the WAL");
  check(engine.pool().free_count() == engine.config().pool_nodes,
        "engine: concurrent run returns every slab node");
  check(engine.queue().size() == 0, "engine: staging ring is empty after drain");
}

}  // namespace

int main() {
  ring_fifo_order();
  ring_bounded();
  ring_conservation();
  ring_fifo_across_wrap();
  freelist_exclusive_ownership();
  record_format_unchanged();
  wal_still_detects_corruption();
  engine_serial_roundtrip();
  engine_concurrent_integrity();

  std::printf("{\"passed\":%zu,\"failed\":%zu,\"failures\":[", passed.size(), failed.size());
  for (std::size_t i = 0; i < failed.size(); ++i) {
    std::printf("%s\"%s\"", i ? "," : "", failed[i].c_str());
  }
  std::printf("]}\n");
  return failed.empty() ? 0 : 1;
}
