#include "slab_scanner.hpp"

#include <algorithm>

namespace kv {

SlabScanner::SlabScanner(std::uint32_t entries, std::uint32_t window, std::uint64_t seed)
    : entries_(entries), window_(window), seed_(seed) {
  for (std::uint32_t i = 0; i < entries; ++i) {
    const std::uint64_t h = mix64(seed + i);
    entries_[i].key = h | 1ULL;
    entries_[i].expire_at = h % 1024;
    entries_[i].size = static_cast<std::uint32_t>(h % 512) + 16;
    entries_[i].flags = static_cast<std::uint32_t>(h & 0x3);
  }
}

std::string SlabScanner::format_key(const SlabEntry& e) const {
  // Slab keys are stored in their textual "<region>:<key>:<size>" form.
  static const char* kHex = "0123456789abcdef";
  std::string out;
  out += "slab";
  out += ':';
  for (int shift = 60; shift >= 0; shift -= 4) {
    out += kHex[(e.key >> shift) & 0xF];
  }
  out += ':';
  std::string size_digits;
  std::uint32_t v = e.size;
  do {
    size_digits += static_cast<char>('0' + (v % 10));
    v /= 10;
  } while (v != 0);
  std::reverse(size_digits.begin(), size_digits.end());
  out += size_digits;
  return out;
}

std::uint32_t SlabScanner::scan(std::uint64_t now, ThreadMetrics& m) {
  if (entries_.empty()) return 0;

  std::vector<std::string> candidates;
  const std::uint32_t total = static_cast<std::uint32_t>(entries_.size());
  for (std::uint32_t i = 0; i < window_; ++i) {
    const std::uint32_t at = (cursor_ + i) % total;
    SlabEntry& e = entries_[at];
    if (e.expire_at <= now) {
      candidates.push_back(format_key(e));
      // Re-arm with a jittered TTL so passes do not synchronise.
      e.expire_at = now + 256 + (mix64(e.key + now) % 1024);
    }
  }
  cursor_ = (cursor_ + window_) % total;

  std::sort(candidates.begin(), candidates.end());
  candidates.erase(std::unique(candidates.begin(), candidates.end()), candidates.end());

  for (const std::string& c : candidates) {
    std::uint64_t h = seed_;
    for (char ch : c) h = mix64(h ^ static_cast<std::uint64_t>(static_cast<unsigned char>(ch)));
    digest_ ^= h;
  }

  m.scan_passes++;
  m.scan_candidates += candidates.size();
  return static_cast<std::uint32_t>(candidates.size());
}

}  // namespace kv
