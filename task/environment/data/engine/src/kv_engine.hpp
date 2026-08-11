// Shard-partitioned key/value engine.
//
// Worker threads run a mixed read/write Zipfian workload. A write claims a slab
// node, fills a record, and stages it on the write-ahead ring. Every worker
// also drains the ring: it applies staged records to the shard index and, when
// a shard is over its watermark, evicts a resident record by rewriting the node
// as a writeback record and publishing it to the eviction stack. Reaper threads
// consume published writebacks and seal them into the WAL.
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

#include "eviction_freelist.hpp"
#include "metrics.hpp"
#include "ring_buffer.hpp"
#include "shard_table.hpp"
#include "slab_scanner.hpp"
#include "wal_writer.hpp"

namespace kv {

struct EngineConfig {
  std::uint32_t shard_count = 8;
  std::uint32_t slots_per_shard = 4096;
  std::uint32_t queue_capacity = 1024;
  std::uint32_t pool_nodes = 2048;
  std::uint64_t key_space = 100000;
  double zipf_theta = 0.99;
  std::uint32_t read_pct = 80;
  std::uint32_t scan_interval = 64;
  std::uint32_t slab_entries = 4096;
  std::uint32_t slab_window = 96;
  std::uint64_t seed = 0x5eed1234ULL;
};

class Engine {
 public:
  explicit Engine(const EngineConfig& cfg);

  Engine(const Engine&) = delete;
  Engine& operator=(const Engine&) = delete;

  // Runs the mixed workload until `stop` is set or `max_ops` operations have
  // been issued (max_ops == 0 means "until stopped").
  void worker_loop(std::uint32_t tid, std::uint64_t max_ops, const std::atomic<bool>& stop,
                   ThreadMetrics& m);

  // Consumes published writeback records until `stop` is set and the pending
  // stack has been drained.
  void reaper_loop(const std::atomic<bool>& stop, ThreadMetrics& m);

  // Single-threaded helpers, used at shutdown and by the self tests.
  std::uint32_t drain_queue(ThreadMetrics& m);
  std::uint32_t drain_pending(ThreadMetrics& m);

  bool read_key(std::uint64_t key, ThreadMetrics& m);
  bool write_key(std::uint64_t key, ThreadMetrics& m);
  bool drain_one(ThreadMetrics& m);

  ShardTable& shard_for(std::uint64_t key) {
    return *shards_[static_cast<std::size_t>(mix64(key ^ 0x51ed270bULL) % shards_.size())];
  }

  const EngineConfig& config() const { return cfg_; }
  RingBuffer& queue() { return queue_; }
  EvictionFreelist& pool() { return pool_; }
  WalWriter& wal() { return wal_; }
  std::uint64_t next_seq() { return seq_.fetch_add(1, std::memory_order_relaxed); }

  // Fold one compaction pass's reclaimed bytes into the pool-wide total.
  void account_reclaimed(std::uint64_t bytes, ThreadMetrics& m);
  std::uint64_t reclaimed_bytes() const {
    return reclaimed_bytes_.load(std::memory_order_relaxed);
  }

  // Record sequence allocator and the WAL sink. Public so that out-of-tree
  // diagnostic tools can inspect them directly.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> seq_;
  WalWriter wal_;

  // Pool-wide reclamation total, on its own line.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> reclaimed_bytes_;

 private:
  EngineConfig cfg_;
  RingBuffer queue_;
  EvictionFreelist pool_;
  std::vector<std::unique_ptr<ShardTable>> shards_;
};

}  // namespace kv
