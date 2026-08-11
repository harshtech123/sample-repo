// Per-thread counters and a log2-bucketed latency histogram.
//
// Every worker and reaper owns exactly one ThreadMetrics instance for the
// lifetime of a run, so none of these fields are ever touched by two threads at
// the same time. They are aggregated once, after all threads have joined.
#pragma once

#include <cstdint>
#include <cstring>
#include <vector>

#include "kv_types.hpp"

namespace kv {

inline constexpr std::size_t kLatencyBuckets = 48;

struct alignas(kCacheLineBytes) ThreadMetrics {
  std::uint64_t ops = 0;
  std::uint64_t reads = 0;
  std::uint64_t writes = 0;
  std::uint64_t hits = 0;
  std::uint64_t misses = 0;

  std::uint64_t queue_push_ok = 0;
  std::uint64_t queue_push_full = 0;
  std::uint64_t queue_pop_ok = 0;
  std::uint64_t queue_pop_empty = 0;
  std::uint64_t cas_retries = 0;

  std::uint64_t pool_acquire_ok = 0;
  std::uint64_t pool_exhausted = 0;
  std::uint64_t evictions = 0;
  std::uint64_t writebacks = 0;
  std::uint64_t table_full = 0;

  std::uint64_t crc_errors = 0;
  std::uint64_t scan_passes = 0;
  std::uint64_t scan_candidates = 0;
  std::uint64_t wal_bytes = 0;

  std::uint64_t latency[kLatencyBuckets] = {};

  void record_latency(std::uint64_t ns) {
    unsigned b = 63u - static_cast<unsigned>(__builtin_clzll(ns | 1ULL));
    if (b >= kLatencyBuckets) b = kLatencyBuckets - 1;
    latency[b]++;
  }
};

struct AggregateMetrics {
  std::uint64_t ops = 0;
  std::uint64_t reads = 0;
  std::uint64_t writes = 0;
  std::uint64_t hits = 0;
  std::uint64_t misses = 0;
  std::uint64_t queue_push_ok = 0;
  std::uint64_t queue_push_full = 0;
  std::uint64_t queue_pop_ok = 0;
  std::uint64_t queue_pop_empty = 0;
  std::uint64_t cas_retries = 0;
  std::uint64_t pool_acquire_ok = 0;
  std::uint64_t pool_exhausted = 0;
  std::uint64_t evictions = 0;
  std::uint64_t writebacks = 0;
  std::uint64_t table_full = 0;
  std::uint64_t crc_errors = 0;
  std::uint64_t scan_passes = 0;
  std::uint64_t scan_candidates = 0;
  std::uint64_t wal_bytes = 0;
  std::uint64_t latency[kLatencyBuckets] = {};

  void add(const ThreadMetrics& m) {
    ops += m.ops;
    reads += m.reads;
    writes += m.writes;
    hits += m.hits;
    misses += m.misses;
    queue_push_ok += m.queue_push_ok;
    queue_push_full += m.queue_push_full;
    queue_pop_ok += m.queue_pop_ok;
    queue_pop_empty += m.queue_pop_empty;
    cas_retries += m.cas_retries;
    pool_acquire_ok += m.pool_acquire_ok;
    pool_exhausted += m.pool_exhausted;
    evictions += m.evictions;
    writebacks += m.writebacks;
    table_full += m.table_full;
    crc_errors += m.crc_errors;
    scan_passes += m.scan_passes;
    scan_candidates += m.scan_candidates;
    wal_bytes += m.wal_bytes;
    for (std::size_t i = 0; i < kLatencyBuckets; ++i) latency[i] += m.latency[i];
  }

  // Upper bound of the bucket holding the requested quantile, in nanoseconds.
  std::uint64_t latency_quantile(double q) const {
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < kLatencyBuckets; ++i) total += latency[i];
    if (total == 0) return 0;
    const std::uint64_t want = static_cast<std::uint64_t>(static_cast<double>(total) * q);
    std::uint64_t seen = 0;
    for (std::size_t i = 0; i < kLatencyBuckets; ++i) {
      seen += latency[i];
      if (seen >= want) return 1ULL << (i + 1);
    }
    return 1ULL << kLatencyBuckets;
  }
};

}  // namespace kv
