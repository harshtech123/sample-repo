// Measures where the engine's concurrently mutated counters actually land in
// memory, by taking addresses on live objects built from the candidate tree.
//
// Declarations are not enough. A counter that carries its own alignment can
// still share a line with the first field of whatever object is composed next
// to it, and alignment says nothing at all about what follows the counter
// inside its own line. The pairs below are either two counters different
// threads mutate, or one such counter and data the hot path reads constantly;
// per the tree's layout convention neither kind may land in one 64-byte block.
//
// Emits one JSON object on stdout. Exit status is always 0; the caller decides
// what the numbers mean.
#include <cstdint>
#include <cstdio>

#include "eviction_freelist.hpp"
#include "kv_engine.hpp"
#include "ring_buffer.hpp"

namespace {

std::uint64_t addr_of(const void* p) { return reinterpret_cast<std::uint64_t>(p); }

std::uint64_t gap(const void* a, const void* b) {
  const std::uint64_t x = addr_of(a);
  const std::uint64_t y = addr_of(b);
  return x > y ? x - y : y - x;
}

// Two objects share a cache line when they fall in the same 64-byte aligned
// block of memory.
int same_line(const void* a, const void* b) {
  return (addr_of(a) / 64) == (addr_of(b) / 64) ? 1 : 0;
}

}  // namespace

int main() {
  kv::RingBuffer ring(1024);
  kv::EvictionFreelist pool(64);
  kv::EngineConfig cfg;
  cfg.shard_count = 2;
  cfg.slots_per_shard = 256;
  cfg.pool_nodes = 64;
  cfg.queue_capacity = 64;
  kv::Engine engine(cfg);

  std::printf(
      "{\"ring_cursor_gap\":%llu,\"ring_cursor_same_line\":%d,"
      "\"pool_top_gap\":%llu,\"pool_top_same_line\":%d,"
      "\"seq_wal_gap\":%llu,\"seq_wal_same_line\":%d,"
      "\"seq_reclaimed_gap\":%llu,\"seq_reclaimed_same_line\":%d,"
      "\"wal_reclaimed_gap\":%llu,\"wal_reclaimed_same_line\":%d,"
      "\"pending_nodes_gap\":%llu,\"pending_nodes_same_line\":%d,"
      "\"reclaimed_config_gap\":%llu,\"reclaimed_config_same_line\":%d,"
      "\"sizeof_ring\":%llu,\"sizeof_freelist\":%llu,"
      "\"sizeof_cell\":%llu,\"sizeof_slab_node\":%llu}\n",
      static_cast<unsigned long long>(gap(&ring.head_, &ring.tail_)),
      same_line(&ring.head_, &ring.tail_),
      static_cast<unsigned long long>(gap(&pool.free_top_, &pool.pending_top_)),
      same_line(&pool.free_top_, &pool.pending_top_),
      static_cast<unsigned long long>(gap(&engine.seq_, &engine.wal_.sealed_)),
      same_line(&engine.seq_, &engine.wal_.sealed_),
      static_cast<unsigned long long>(gap(&engine.seq_, &engine.reclaimed_bytes_)),
      same_line(&engine.seq_, &engine.reclaimed_bytes_),
      static_cast<unsigned long long>(gap(&engine.wal_.sealed_, &engine.reclaimed_bytes_)),
      same_line(&engine.wal_.sealed_, &engine.reclaimed_bytes_),
      static_cast<unsigned long long>(gap(&pool.pending_top_, &pool.nodes_)),
      same_line(&pool.pending_top_, &pool.nodes_),
      static_cast<unsigned long long>(gap(&engine.reclaimed_bytes_, &engine.config())),
      same_line(&engine.reclaimed_bytes_, &engine.config()),
      static_cast<unsigned long long>(sizeof(kv::RingBuffer)),
      static_cast<unsigned long long>(sizeof(kv::EvictionFreelist)),
      static_cast<unsigned long long>(sizeof(kv::RingBuffer::Cell)),
      static_cast<unsigned long long>(sizeof(kv::SlabNode)));
  return 0;
}
