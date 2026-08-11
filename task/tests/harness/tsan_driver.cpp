// Concurrent mutation workload used as the memory-model oracle.
//
// Built with -fsanitize=thread and run for a fixed 100,000 operations across
// four workers and two reapers, so every publication path in the engine (WAL
// ring handoff, eviction publish, slab recycle) is exercised by more than one
// thread. Any missing happens-before edge shows up as a ThreadSanitizer report
// regardless of what the underlying hardware happens to do.
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

#include "kv_engine.hpp"
#include "metrics.hpp"

int main() {
  kv::EngineConfig cfg;
  cfg.scan_interval = 0;   // the expiry scanner is thread private; skip it here
  cfg.pool_nodes = 256;    // small pool so nodes are recycled across threads
  cfg.queue_capacity = 256;
  cfg.shard_count = 4;     // small index so the eviction path runs hot
  cfg.slots_per_shard = 256;
  kv::Engine engine(cfg);

  const std::uint32_t workers = 4;
  const std::uint32_t reapers = 2;
  const std::uint64_t ops_per_worker = 25000;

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

  std::printf("{\"ops\":%llu,\"evictions\":%llu,\"writebacks\":%llu,\"crc_errors\":%llu}\n",
              static_cast<unsigned long long>(agg.ops),
              static_cast<unsigned long long>(agg.evictions),
              static_cast<unsigned long long>(agg.writebacks),
              static_cast<unsigned long long>(agg.crc_errors));
  return 0;
}
