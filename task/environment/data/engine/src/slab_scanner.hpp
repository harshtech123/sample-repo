// Background expiry compaction over a worker's slab region.
//
// Each worker owns its own scanner and its own slab region, so a compaction
// pass never touches another thread's state. A pass collects the keys that have
// aged out, normalises them into their on-disk textual form, deduplicates, and
// folds the survivors into the region's rolling digest.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "kv_types.hpp"
#include "metrics.hpp"

namespace kv {

struct SlabEntry {
  std::uint64_t key;
  std::uint64_t expire_at;
  std::uint32_t size;
  std::uint32_t flags;
};

class SlabScanner {
 public:
  SlabScanner(std::uint32_t entries, std::uint32_t window, std::uint64_t seed);

  // Run one compaction pass. Returns the number of expired entries reclaimed.
  std::uint32_t scan(std::uint64_t now, ThreadMetrics& m);

  std::uint64_t digest() const { return digest_; }

  // Average bytes held by one slab entry; charged per reclaimed entry.
  std::uint64_t entry_bytes() const { return 96; }

 private:
  std::string format_key(const SlabEntry& e) const;

  std::vector<SlabEntry> entries_;
  std::uint32_t window_;
  std::uint32_t cursor_ = 0;
  std::uint64_t digest_ = 0;
  std::uint64_t seed_;
};

}  // namespace kv
