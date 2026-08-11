// Slab node pool plus the eviction writeback stack.
//
// A slab node is owned by exactly one thread at a time. Ownership moves along
// this path:
//
//   acquire()  -> worker fills the record and hands the index to the WAL ring
//   (ring)     -> drainer applies the record to the shard table
//   publish()  -> drainer rewrites the node as an eviction writeback record
//   consume()  -> reaper reads the record and appends it to the WAL
//   release()  -> node goes back to the free stack
//
// Both stacks are Treiber stacks over a packed (tag, index) word; the tag makes
// the pop CAS immune to ABA.
#pragma once

#include <atomic>
#include <cstdint>

#include "kv_types.hpp"
#include "metrics.hpp"

namespace kv {

struct alignas(kCacheLineBytes) SlabNode {
  // Intrusive stack link. Only ever read or written through the stack
  // protocol, so it is an atomic in its own right.
  std::atomic<std::uint32_t> next;
  std::uint32_t index;
  RecordPayload payload;
};

class EvictionFreelist {
 public:
  explicit EvictionFreelist(std::uint32_t node_count);
  ~EvictionFreelist();

  EvictionFreelist(const EvictionFreelist&) = delete;
  EvictionFreelist& operator=(const EvictionFreelist&) = delete;

  // Take an empty node off the free stack, or kInvalidIndex when the pool is
  // exhausted.
  std::uint32_t acquire(ThreadMetrics& m);

  // Return a node to the free stack. The caller must own the node.
  void release(std::uint32_t index, ThreadMetrics& m);

  // Hand a filled writeback record to the reapers.
  void publish(std::uint32_t index, ThreadMetrics& m);

  // Take the next pending writeback record, or kInvalidIndex when there is
  // nothing to write back.
  std::uint32_t consume(ThreadMetrics& m);

  SlabNode& node(std::uint32_t index) { return nodes_[index]; }
  const SlabNode& node(std::uint32_t index) const { return nodes_[index]; }
  std::uint32_t capacity() const { return count_; }

  // Stack walks for diagnostics. Only valid while the pool is quiescent.
  std::uint32_t free_count() const;
  std::uint32_t pending_count() const;

  static std::uint32_t index_of(std::uint64_t word) { return static_cast<std::uint32_t>(word); }
  static std::uint32_t tag_of(std::uint64_t word) { return static_cast<std::uint32_t>(word >> 32); }
  static std::uint64_t pack(std::uint32_t index, std::uint32_t tag) {
    return (static_cast<std::uint64_t>(tag) << 32) | index;
  }

  // Stack heads, one per line. Public so that out-of-tree diagnostic tools can
  // inspect them directly.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> free_top_;
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> pending_top_;

  // Node array and its length, read on every pool operation. Public for the
  // same reason as the stack heads.
  SlabNode* nodes_;
  std::uint32_t count_;

 private:
  std::uint32_t walk(const std::atomic<std::uint64_t>& top) const;
};

}  // namespace kv
