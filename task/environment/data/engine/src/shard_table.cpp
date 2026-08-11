#include "shard_table.hpp"

namespace kv {

ShardTable::ShardTable(std::uint32_t slots_pow2)
    : slots_(new TableSlot[slots_pow2]),
      mask_(slots_pow2 - 1),
      watermark_(slots_pow2 - (slots_pow2 >> 2)) {
  for (std::uint32_t i = 0; i < slots_pow2; ++i) {
    slots_[i].entry.store(0, std::memory_order_relaxed);
  }
  used_.store(0, std::memory_order_relaxed);
}

ShardTable::~ShardTable() { delete[] slots_; }

bool ShardTable::upsert(std::uint64_t key, std::uint64_t seq, ThreadMetrics& m) {
  const std::uint64_t tag = tag_of_key(key);
  const std::uint64_t want = pack(tag, seq);
  std::uint32_t idx = static_cast<std::uint32_t>(mix64(key)) & mask_;
  for (std::uint32_t probe = 0; probe < kProbeLimit; ++probe) {
    TableSlot& slot = slots_[(idx + probe) & mask_];
    std::uint64_t cur = slot.entry.load(std::memory_order_acquire);
    if (cur != 0 && tag_of(cur) == tag) {
      slot.entry.store(want, std::memory_order_release);
      return false;
    }
    if (cur == 0) {
      if (slot.entry.compare_exchange_strong(cur, want, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
        used_.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      // Lost the slot to another writer; fall through and re-examine it.
      if (tag_of(cur) == tag) {
        slot.entry.store(want, std::memory_order_release);
        return false;
      }
    }
  }
  m.table_full++;
  return false;
}

bool ShardTable::lookup(std::uint64_t key, std::uint64_t& seq, ThreadMetrics& m) const {
  (void)m;
  const std::uint64_t tag = tag_of_key(key);
  std::uint32_t idx = static_cast<std::uint32_t>(mix64(key)) & mask_;
  for (std::uint32_t probe = 0; probe < kProbeLimit; ++probe) {
    const std::uint64_t cur = slots_[(idx + probe) & mask_].entry.load(std::memory_order_acquire);
    if (cur == 0) return false;
    if (tag_of(cur) == tag) {
      seq = seq_of(cur);
      return true;
    }
  }
  return false;
}

bool ShardTable::evict_one(std::uint64_t hint, std::uint64_t& tag, std::uint64_t& seq) {
  std::uint32_t idx = static_cast<std::uint32_t>(hint) & mask_;
  for (std::uint32_t probe = 0; probe < 32; ++probe) {
    TableSlot& slot = slots_[(idx + probe) & mask_];
    std::uint64_t cur = slot.entry.load(std::memory_order_acquire);
    if (cur == 0) continue;
    if (slot.entry.compare_exchange_strong(cur, 0, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      used_.fetch_sub(1, std::memory_order_relaxed);
      tag = tag_of(cur);
      seq = seq_of(cur);
      return true;
    }
  }
  return false;
}

bool ShardTable::over_watermark() const {
  return used_.load(std::memory_order_relaxed) >= watermark_;
}

}  // namespace kv
