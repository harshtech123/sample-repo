// Workload driver for the KV engine.
//
//   kv_engine --mode=stress --threads=4 --reapers=2 --seconds=5
//   kv_engine --mode=queue  --threads=4 --ops=2000000
//
// Both modes emit a single JSON object on stdout; --json=<path> also writes it
// to a file.
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "kv_engine.hpp"
#include "metrics.hpp"
#include "ring_buffer.hpp"

namespace {

struct Options {
  std::string mode = "stress";
  std::uint32_t threads = 4;
  std::uint32_t reapers = 2;
  double seconds = 5.0;
  std::uint64_t ops = 0;
  std::uint64_t seed = 0x5eed1234ULL;
  std::uint32_t scan_interval = 64;
  std::string json_path;
};

bool starts_with(const char* s, const char* prefix, const char** rest) {
  const std::size_t n = std::strlen(prefix);
  if (std::strncmp(s, prefix, n) == 0) {
    *rest = s + n;
    return true;
  }
  return false;
}

Options parse(int argc, char** argv) {
  Options o;
  const char* rest = nullptr;
  for (int i = 1; i < argc; ++i) {
    if (starts_with(argv[i], "--mode=", &rest)) {
      o.mode = rest;
    } else if (starts_with(argv[i], "--threads=", &rest)) {
      o.threads = static_cast<std::uint32_t>(std::strtoul(rest, nullptr, 10));
    } else if (starts_with(argv[i], "--reapers=", &rest)) {
      o.reapers = static_cast<std::uint32_t>(std::strtoul(rest, nullptr, 10));
    } else if (starts_with(argv[i], "--seconds=", &rest)) {
      o.seconds = std::strtod(rest, nullptr);
    } else if (starts_with(argv[i], "--ops=", &rest)) {
      o.ops = std::strtoull(rest, nullptr, 10);
    } else if (starts_with(argv[i], "--seed=", &rest)) {
      o.seed = std::strtoull(rest, nullptr, 0);
    } else if (starts_with(argv[i], "--scan-interval=", &rest)) {
      o.scan_interval = static_cast<std::uint32_t>(std::strtoul(rest, nullptr, 10));
    } else if (starts_with(argv[i], "--json=", &rest)) {
      o.json_path = rest;
    } else {
      std::fprintf(stderr, "unknown option: %s\n", argv[i]);
      std::exit(2);
    }
  }
  if (o.threads == 0) o.threads = 1;
  return o;
}

void emit(const Options& o, const std::string& json) {
  std::fputs(json.c_str(), stdout);
  std::fputc('\n', stdout);
  if (!o.json_path.empty()) {
    std::FILE* f = std::fopen(o.json_path.c_str(), "w");
    if (f != nullptr) {
      std::fputs(json.c_str(), f);
      std::fputc('\n', f);
      std::fclose(f);
    }
  }
}

std::string num(double v) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.3f", v);
  return buf;
}

std::string num(std::uint64_t v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%llu", static_cast<unsigned long long>(v));
  return buf;
}

int run_stress(const Options& o) {
  kv::EngineConfig cfg;
  cfg.seed = o.seed;
  cfg.scan_interval = o.scan_interval;
  kv::Engine engine(cfg);

  const std::uint32_t total = o.threads + o.reapers;
  std::vector<kv::ThreadMetrics> metrics(total);
  std::atomic<bool> stop{false};
  std::atomic<std::uint32_t> ready{0};
  std::atomic<bool> go{false};
  std::vector<std::thread> threads;

  for (std::uint32_t t = 0; t < o.threads; ++t) {
    threads.emplace_back([&, t] {
      ready.fetch_add(1, std::memory_order_release);
      while (!go.load(std::memory_order_acquire)) {
      }
      engine.worker_loop(t, o.ops, stop, metrics[t]);
    });
  }
  for (std::uint32_t r = 0; r < o.reapers; ++r) {
    threads.emplace_back([&, r] {
      ready.fetch_add(1, std::memory_order_release);
      while (!go.load(std::memory_order_acquire)) {
      }
      engine.reaper_loop(stop, metrics[o.threads + r]);
    });
  }

  while (ready.load(std::memory_order_acquire) != total) {
  }
  const auto t0 = std::chrono::steady_clock::now();
  go.store(true, std::memory_order_release);

  if (o.ops == 0) {
    std::this_thread::sleep_for(std::chrono::duration<double>(o.seconds));
    stop.store(true, std::memory_order_relaxed);
  } else {
    for (std::uint32_t t = 0; t < o.threads; ++t) threads[t].join();
    stop.store(true, std::memory_order_relaxed);
  }
  for (std::thread& th : threads) {
    if (th.joinable()) th.join();
  }
  const double elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

  kv::ThreadMetrics tail;
  engine.drain_queue(tail);
  engine.drain_pending(tail);

  kv::AggregateMetrics agg;
  for (const kv::ThreadMetrics& m : metrics) agg.add(m);
  agg.add(tail);

  const std::uint64_t queue_ops = agg.queue_push_ok + agg.queue_pop_ok;
  std::string json = "{";
  json += "\"mode\":\"stress\"";
  json += ",\"threads\":" + num(static_cast<std::uint64_t>(o.threads));
  json += ",\"reapers\":" + num(static_cast<std::uint64_t>(o.reapers));
  json += ",\"elapsed_sec\":" + num(elapsed);
  json += ",\"ops\":" + num(agg.ops);
  json += ",\"qps\":" + num(elapsed > 0 ? static_cast<double>(agg.ops) / elapsed : 0.0);
  json += ",\"reads\":" + num(agg.reads);
  json += ",\"writes\":" + num(agg.writes);
  json += ",\"hits\":" + num(agg.hits);
  json += ",\"misses\":" + num(agg.misses);
  json += ",\"evictions\":" + num(agg.evictions);
  json += ",\"writebacks\":" + num(agg.writebacks);
  json += ",\"wal_sealed\":" + num(engine.wal().sealed());
  json += ",\"atomic_cas_retries\":" + num(agg.cas_retries);
  json += ",\"cas_retries_per_queue_op\":" +
          num(queue_ops ? static_cast<double>(agg.cas_retries) / static_cast<double>(queue_ops)
                        : 0.0);
  json += ",\"queue_push_full\":" + num(agg.queue_push_full);
  json += ",\"queue_pop_empty\":" + num(agg.queue_pop_empty);
  json += ",\"pool_exhausted\":" + num(agg.pool_exhausted);
  json += ",\"table_full\":" + num(agg.table_full);
  json += ",\"scan_passes\":" + num(agg.scan_passes);
  json += ",\"scan_candidates\":" + num(agg.scan_candidates);
  json += ",\"p50_ns\":" + num(agg.latency_quantile(0.50));
  json += ",\"p99_ns\":" + num(agg.latency_quantile(0.99));
  json += ",\"p999_ns\":" + num(agg.latency_quantile(0.999));
  json += ",\"crc_errors\":" + num(agg.crc_errors);
  json += "}";
  emit(o, json);
  return agg.crc_errors == 0 ? 0 : 1;
}

int run_queue(const Options& o) {
  const std::uint64_t iters = o.ops != 0 ? o.ops : 1000000;
  kv::RingBuffer ring(4096);
  kv::ThreadMetrics seed_metrics;
  for (std::uint64_t i = 0; i < 1024; ++i) ring.push(static_cast<std::uint32_t>(i), seed_metrics);

  std::vector<kv::ThreadMetrics> metrics(o.threads);
  std::atomic<std::uint32_t> ready{0};
  std::atomic<bool> go{false};
  std::vector<std::thread> threads;
  for (std::uint32_t t = 0; t < o.threads; ++t) {
    threads.emplace_back([&, t] {
      kv::ThreadMetrics& m = metrics[t];
      const bool producer = (t % 2) == 0;
      ready.fetch_add(1, std::memory_order_release);
      while (!go.load(std::memory_order_acquire)) {
      }
      std::uint32_t v = 0;
      for (std::uint64_t i = 0; i < iters; ++i) {
        if (producer) {
          while (!ring.push(static_cast<std::uint32_t>(i), m)) {
          }
        } else {
          while (!ring.pop(v, m)) {
          }
        }
      }
    });
  }
  while (ready.load(std::memory_order_acquire) != o.threads) {
  }
  const auto t0 = std::chrono::steady_clock::now();
  go.store(true, std::memory_order_release);
  for (std::thread& th : threads) th.join();
  const double elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

  kv::AggregateMetrics agg;
  for (const kv::ThreadMetrics& m : metrics) agg.add(m);
  const std::uint64_t queue_ops = agg.queue_push_ok + agg.queue_pop_ok;

  std::string json = "{";
  json += "\"mode\":\"queue\"";
  json += ",\"threads\":" + num(static_cast<std::uint64_t>(o.threads));
  json += ",\"elapsed_sec\":" + num(elapsed);
  json += ",\"queue_ops\":" + num(queue_ops);
  json += ",\"queue_ops_per_sec\":" +
          num(elapsed > 0 ? static_cast<double>(queue_ops) / elapsed : 0.0);
  json += ",\"atomic_cas_retries\":" + num(agg.cas_retries);
  json += ",\"cas_retries_per_queue_op\":" +
          num(queue_ops ? static_cast<double>(agg.cas_retries) / static_cast<double>(queue_ops)
                        : 0.0);
  json += ",\"queue_push_full\":" + num(agg.queue_push_full);
  json += ",\"queue_pop_empty\":" + num(agg.queue_pop_empty);
  json += "}";
  emit(o, json);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const Options o = parse(argc, argv);
  if (o.mode == "stress") return run_stress(o);
  if (o.mode == "queue") return run_queue(o);
  std::fprintf(stderr, "unknown mode: %s\n", o.mode.c_str());
  return 2;
}
