#include "eviction_freelist.hpp"

namespace kv {

EvictionFreelist::EvictionFreelist(std::uint32_t node_count)
    : nodes_(new SlabNode[node_count]), count_(node_count) {
  free_top_.store(pack(kInvalidIndex, 0), std::memory_order_relaxed);
  pending_top_.store(pack(kInvalidIndex, 0), std::memory_order_relaxed);
  for (std::uint32_t i = 0; i < count_; ++i) {
    nodes_[i].index = i;
    nodes_[i].next.store(kInvalidIndex, std::memory_order_relaxed);
    nodes_[i].payload = RecordPayload{};
  }
  // Seed the free stack in reverse so index 0 ends up on top.
  for (std::uint32_t i = count_; i > 0; --i) {
    const std::uint32_t idx = i - 1;
    const std::uint64_t cur = free_top_.load(std::memory_order_relaxed);
    nodes_[idx].next.store(index_of(cur), std::memory_order_relaxed);
    free_top_.store(pack(idx, tag_of(cur) + 1), std::memory_order_relaxed);
  }
}

EvictionFreelist::~EvictionFreelist() { delete[] nodes_; }

std::uint32_t EvictionFreelist::acquire(ThreadMetrics& m) {
  std::uint64_t cur = free_top_.load(std::memory_order_acquire);
  for (;;) {
    const std::uint32_t index = index_of(cur);
    if (index == kInvalidIndex) {
      m.pool_exhausted++;
      return kInvalidIndex;
    }
    const std::uint32_t next = nodes_[index].next.load(std::memory_order_relaxed);
    const std::uint64_t desired = pack(next, tag_of(cur) + 1);
    if (free_top_.compare_exchange_weak(cur, desired, std::memory_order_acquire,
                                        std::memory_order_acquire)) {
      m.pool_acquire_ok++;
      return index;
    }
    m.cas_retries++;
  }
}

void EvictionFreelist::release(std::uint32_t index, ThreadMetrics& m) {
  std::uint64_t cur = free_top_.load(std::memory_order_relaxed);
  for (;;) {
    nodes_[index].next.store(index_of(cur), std::memory_order_relaxed);
    const std::uint64_t desired = pack(index, tag_of(cur) + 1);
    if (free_top_.compare_exchange_weak(cur, desired, std::memory_order_acq_rel,
                                        std::memory_order_relaxed)) {
      return;
    }
    m.cas_retries++;
  }
}

void EvictionFreelist::publish(std::uint32_t index, ThreadMetrics& m) {
  std::uint64_t cur = pending_top_.load(std::memory_order_relaxed);
  for (;;) {
    nodes_[index].next.store(index_of(cur), std::memory_order_relaxed);
    // Bumping the tag is what keeps a concurrent consume() safe: a reaper that
    // read the old head cannot win the exchange against the new tag.
    const std::uint64_t desired = pack(index, tag_of(cur) + 1);
    if (pending_top_.compare_exchange_weak(cur, desired, std::memory_order_acquire,
                                           std::memory_order_relaxed)) {
      return;
    }
    m.cas_retries++;
  }
}

std::uint32_t EvictionFreelist::consume(ThreadMetrics& m) {
  std::uint64_t cur = pending_top_.load(std::memory_order_acquire);
  for (;;) {
    const std::uint32_t index = index_of(cur);
    if (index == kInvalidIndex) return kInvalidIndex;
    const std::uint32_t next = nodes_[index].next.load(std::memory_order_relaxed);
    const std::uint64_t desired = pack(next, tag_of(cur) + 1);
    if (pending_top_.compare_exchange_weak(cur, desired, std::memory_order_acquire,
                                           std::memory_order_acquire)) {
      return index;
    }
    m.cas_retries++;
  }
}

std::uint32_t EvictionFreelist::walk(const std::atomic<std::uint64_t>& top) const {
  std::uint32_t n = 0;
  std::uint32_t index = index_of(top.load(std::memory_order_relaxed));
  while (index != kInvalidIndex && n <= count_) {
    ++n;
    index = nodes_[index].next.load(std::memory_order_relaxed);
  }
  return n;
}

std::uint32_t EvictionFreelist::free_count() const { return walk(free_top_); }

std::uint32_t EvictionFreelist::pending_count() const { return walk(pending_top_); }

}  // namespace kv
