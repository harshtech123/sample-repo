// Open-addressing index for one shard.
//
// A slot is a single 64-bit word: 40 bits of key tag and 24 bits of sequence
// number, with zero meaning "empty". Keeping the whole entry in one word means
// readers never observe a half-updated slot, and one slot per cache line keeps
// concurrent writers on different slots off each other's lines.
#pragma once

#include <atomic>
#include <cstdint>

#include "kv_types.hpp"
#include "metrics.hpp"

namespace kv {

struct alignas(kCacheLineBytes) TableSlot {
  std::atomic<std::uint64_t> entry;
};

class ShardTable {
 public:
  explicit ShardTable(std::uint32_t slots_pow2);
  ~ShardTable();

  ShardTable(const ShardTable&) = delete;
  ShardTable& operator=(const ShardTable&) = delete;

  static constexpr std::uint32_t kProbeLimit = 8;
  static constexpr std::uint64_t kSeqBits = 24;
  static constexpr std::uint64_t kSeqMask = (1ULL << kSeqBits) - 1;

  static std::uint64_t tag_of_key(std::uint64_t key) {
    return ((mix64(key) >> kSeqBits) | 1ULL) & ((1ULL << 40) - 1);
  }
  static std::uint64_t pack(std::uint64_t tag, std::uint64_t seq) {
    return (tag << kSeqBits) | (seq & kSeqMask);
  }
  static std::uint64_t tag_of(std::uint64_t entry) { return entry >> kSeqBits; }
  static std::uint64_t seq_of(std::uint64_t entry) { return entry & kSeqMask; }

  // Insert or overwrite. Returns true when the key occupied a new slot.
  bool upsert(std::uint64_t key, std::uint64_t seq, ThreadMetrics& m);

  // Returns true when the key is resident; `seq` receives its sequence number.
  bool lookup(std::uint64_t key, std::uint64_t& seq, ThreadMetrics& m) const;

  // Clear one resident slot at or after `hint`. Returns its tag and sequence.
  bool evict_one(std::uint64_t hint, std::uint64_t& tag, std::uint64_t& seq);

  bool over_watermark() const;
  std::uint32_t used() const { return used_.load(std::memory_order_relaxed); }
  std::uint32_t slots() const { return mask_ + 1; }

 private:
  TableSlot* slots_;
  std::uint32_t mask_;
  std::uint32_t watermark_;
  alignas(kCacheLineBytes) std::atomic<std::uint32_t> used_;
};

}  // namespace kv
