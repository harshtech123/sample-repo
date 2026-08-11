// Bounded MPMC index queue used as the engine's write-ahead staging ring.
//
// Slot handoff follows the standard sequence-number protocol: a producer claims
// a ticket, writes the slot, and publishes it with a release store on the
// slot's sequence counter; a consumer that observes the published sequence with
// an acquire load is guaranteed to see the slot payload.
//
// The queue also maintains a soft backpressure watermark, so a producer reads
// the consumer cursor on every enqueue and a consumer reads the producer cursor
// on every dequeue.
#pragma once

#include <atomic>
#include <cstdint>
#include <new>

#include "kv_types.hpp"
#include "metrics.hpp"

namespace kv {

class RingBuffer {
 public:
  // One slot per cache line: producers and consumers walk the ring at
  // independent rates and must not disturb each other's slots.
  struct alignas(kCacheLineBytes) Cell {
    std::atomic<std::uint64_t> seq;
    std::uint32_t value;
    std::uint32_t reserved;
  };

  explicit RingBuffer(std::uint64_t capacity_pow2)
      : cells_(new Cell[capacity_pow2]),
        capacity_(capacity_pow2),
        mask_(capacity_pow2 - 1),
        watermark_(capacity_pow2 - (capacity_pow2 >> 2)) {
    for (std::uint64_t i = 0; i < capacity_pow2; ++i) {
      cells_[i].seq.store(i, std::memory_order_relaxed);
      cells_[i].value = 0;
      cells_[i].reserved = 0;
    }
    head_.store(0, std::memory_order_relaxed);
    tail_.store(0, std::memory_order_relaxed);
  }

  ~RingBuffer() { delete[] cells_; }

  RingBuffer(const RingBuffer&) = delete;
  RingBuffer& operator=(const RingBuffer&) = delete;

  std::uint64_t capacity() const { return capacity_; }

  // Approximate depth. Only meaningful when the ring is quiescent.
  std::uint64_t size() const {
    const std::uint64_t h = head_.load(std::memory_order_relaxed);
    const std::uint64_t t = tail_.load(std::memory_order_relaxed);
    return h - t;
  }

  // Enqueue a slab index. Returns false when the ring is at or above the
  // backpressure watermark, or when the target cell is still in flight.
  bool push(std::uint32_t value, ThreadMetrics& m) {
    std::uint64_t pos = head_.load(std::memory_order_relaxed);
    for (;;) {
      const std::uint64_t drained = tail_.load(std::memory_order_relaxed);
      if (pos - drained >= watermark_) {
        m.queue_push_full++;
        return false;
      }
      Cell& cell = cells_[pos & mask_];
      const std::uint64_t seq = cell.seq.load(std::memory_order_acquire);
      const std::int64_t diff = static_cast<std::int64_t>(seq) - static_cast<std::int64_t>(pos);
      if (diff == 0) {
        if (head_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                        std::memory_order_relaxed)) {
          cell.value = value;
          cell.seq.store(pos + 1, std::memory_order_release);
          m.queue_push_ok++;
          return true;
        }
        m.cas_retries++;
      } else {
        pos = head_.load(std::memory_order_relaxed);
        m.cas_retries++;
      }
    }
  }

  // Dequeue a slab index. Returns false when the ring is empty or the head cell
  // has been claimed but not yet published.
  bool pop(std::uint32_t& out, ThreadMetrics& m) {
    std::uint64_t pos = tail_.load(std::memory_order_relaxed);
    for (;;) {
      const std::uint64_t produced = head_.load(std::memory_order_relaxed);
      if (pos >= produced) {
        m.queue_pop_empty++;
        return false;
      }
      Cell& cell = cells_[pos & mask_];
      const std::uint64_t seq = cell.seq.load(std::memory_order_acquire);
      const std::int64_t diff = static_cast<std::int64_t>(seq) - static_cast<std::int64_t>(pos + 1);
      if (diff == 0) {
        if (tail_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                        std::memory_order_relaxed)) {
          out = cell.value;
          cell.seq.store(pos + capacity_, std::memory_order_release);
          m.queue_pop_ok++;
          return true;
        }
        m.cas_retries++;
      } else {
        pos = tail_.load(std::memory_order_relaxed);
        m.cas_retries++;
      }
    }
  }

  // Immutable after construction.
  Cell* cells_;
  std::uint64_t capacity_;
  std::uint64_t mask_;
  std::uint64_t watermark_;

  // Enqueue and dequeue cursors, moved off the line holding the configuration
  // above so that cursor traffic does not evict it. Public so that out-of-tree
  // diagnostic tools can inspect them directly.
  alignas(kCacheLineBytes) std::atomic<std::uint64_t> head_;
  std::atomic<std::uint64_t> tail_;
};

}  // namespace kv
