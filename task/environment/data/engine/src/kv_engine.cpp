#include "kv_engine.hpp"

#include <chrono>
#include <thread>

#include "crc64.hpp"
#include "rng.hpp"

namespace kv {
namespace {

std::uint64_t now_ns() {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

void seal_record(RecordPayload& p, std::uint64_t key, std::uint64_t seq, std::uint32_t kind) {
  p.key = key;
  p.seq = seq;
  p.value_len = static_cast<std::uint32_t>(kValueBytes);
  p.kind = kind;
  fill_value(p.value, key, seq);
  p.crc = crc64(&p, kRecordCrcSpan);
}

}  // namespace

Engine::Engine(const EngineConfig& cfg)
    : cfg_(cfg), queue_(cfg.queue_capacity), pool_(cfg.pool_nodes) {
  seq_.store(1, std::memory_order_relaxed);
  reclaimed_bytes_.store(0, std::memory_order_relaxed);
  shards_.reserve(cfg.shard_count);
  for (std::uint32_t i = 0; i < cfg.shard_count; ++i) {
    shards_.push_back(std::make_unique<ShardTable>(cfg.slots_per_shard));
  }
}

void Engine::account_reclaimed(std::uint64_t bytes, ThreadMetrics& m) {
  std::uint64_t cur = reclaimed_bytes_.load(std::memory_order_relaxed);
  while (!reclaimed_bytes_.compare_exchange_weak(cur, cur + bytes, std::memory_order_relaxed,
                                                 std::memory_order_relaxed)) {
    m.cas_retries++;
  }
}

bool Engine::read_key(std::uint64_t key, ThreadMetrics& m) {
  std::uint64_t seq = 0;
  const bool hit = shard_for(key).lookup(key, seq, m);
  m.reads++;
  if (hit) {
    m.hits++;
  } else {
    m.misses++;
  }
  return hit;
}

bool Engine::write_key(std::uint64_t key, ThreadMetrics& m) {
  m.writes++;
  const std::uint32_t index = pool_.acquire(m);
  if (index == kInvalidIndex) return false;

  SlabNode& node = pool_.node(index);
  seal_record(node.payload, key, next_seq(), kKindWrite);

  if (!queue_.push(index, m)) {
    pool_.release(index, m);
    return false;
  }
  return true;
}

bool Engine::drain_one(ThreadMetrics& m) {
  std::uint32_t index = kInvalidIndex;
  if (!queue_.pop(index, m)) return false;

  SlabNode& node = pool_.node(index);
  if (crc64(&node.payload, kRecordCrcSpan) != node.payload.crc) {
    m.crc_errors++;
  }

  ShardTable& shard = shard_for(node.payload.key);
  shard.upsert(node.payload.key, node.payload.seq, m);

  if (shard.over_watermark()) {
    std::uint64_t victim_tag = 0;
    std::uint64_t victim_seq = 0;
    if (shard.evict_one(mix64(node.payload.seq), victim_tag, victim_seq)) {
      // Reuse the node we already own to carry the writeback record.
      seal_record(node.payload, victim_tag, victim_seq, kKindWriteback);
      pool_.publish(index, m);
      m.evictions++;
      return true;
    }
  }

  pool_.release(index, m);
  return true;
}

void Engine::worker_loop(std::uint32_t tid, std::uint64_t max_ops, const std::atomic<bool>& stop,
                         ThreadMetrics& m) {
  ZipfianGenerator zipf(cfg_.key_space, cfg_.zipf_theta, cfg_.seed + tid * 0x9e37ULL);
  SplitMix64 coin(cfg_.seed * 31 + tid + 7);
  SlabScanner scanner(cfg_.slab_entries, cfg_.slab_window, cfg_.seed + tid);

  std::uint64_t issued = 0;
  while (!stop.load(std::memory_order_relaxed)) {
    if (max_ops != 0 && issued >= max_ops) break;
    const std::uint64_t t0 = now_ns();
    const std::uint64_t key = zipf.next_key();

    if (coin.next_below(100) < cfg_.read_pct) {
      read_key(key, m);
    } else {
      write_key(key, m);
    }

    drain_one(m);

    if (cfg_.scan_interval != 0 && (issued % cfg_.scan_interval) == 0) {
      // What the pass reclaimed is charged to the pool-wide total.
      const std::uint32_t reclaimed = scanner.scan(issued + tid, m);
      account_reclaimed(reclaimed * scanner.entry_bytes(), m);
    }

    m.ops++;
    m.record_latency(now_ns() - t0);
    ++issued;
  }
}

void Engine::reaper_loop(const std::atomic<bool>& stop, ThreadMetrics& m) {
  for (;;) {
    const std::uint32_t index = pool_.consume(m);
    if (index == kInvalidIndex) {
      if (stop.load(std::memory_order_relaxed)) return;
      std::this_thread::yield();
      continue;
    }
    SlabNode& node = pool_.node(index);
    wal_.append(node.payload, m);
    pool_.release(index, m);
    m.writebacks++;
  }
}

std::uint32_t Engine::drain_queue(ThreadMetrics& m) {
  std::uint32_t drained = 0;
  while (drain_one(m)) ++drained;
  return drained;
}

std::uint32_t Engine::drain_pending(ThreadMetrics& m) {
  std::uint32_t drained = 0;
  for (;;) {
    const std::uint32_t index = pool_.consume(m);
    if (index == kInvalidIndex) break;
    SlabNode& node = pool_.node(index);
    wal_.append(node.payload, m);
    pool_.release(index, m);
    m.writebacks++;
    ++drained;
  }
  return drained;
}

}  // namespace kv
