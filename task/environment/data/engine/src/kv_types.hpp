// Shared value types for the shard-partitioned KV engine.
//
// Layout convention for this tree: every piece of mutable state that more than
// one thread can touch is isolated to its own cache line (kCacheLineBytes).
// Read-only configuration may share a line with anything.
#pragma once

#include <cstddef>
#include <cstdint>

namespace kv {

inline constexpr std::size_t kCacheLineBytes = 64;

// Bytes of opaque value data carried by a single record.
inline constexpr std::size_t kValueBytes = 40;

inline constexpr std::uint32_t kInvalidIndex = 0xFFFFFFFFu;

// Record kinds carried through the write-ahead queue and the eviction path.
enum RecordKind : std::uint32_t {
  kKindWrite = 0,      // freshly written user record
  kKindWriteback = 1,  // evicted record on its way to the WAL
};

// A slab-resident record. `crc` covers every byte that precedes it, so any
// torn or stale read of the payload is detectable by the consumer.
struct RecordPayload {
  std::uint64_t key;
  std::uint64_t seq;
  std::uint32_t value_len;
  std::uint32_t kind;
  std::uint8_t value[kValueBytes];
  std::uint64_t crc;
};

// Byte span the record checksum is computed over.
inline constexpr std::size_t kRecordCrcSpan = offsetof(RecordPayload, crc);

static_assert(sizeof(RecordPayload) == 72, "unexpected record layout");
static_assert(kRecordCrcSpan == 64, "unexpected checksum span");

// 64-bit finalizer used for key scrambling and value derivation.
inline std::uint64_t mix64(std::uint64_t x) {
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  x *= 0xc4ceb9fe1a85ec53ULL;
  x ^= x >> 33;
  return x;
}

// Deterministic value bytes for a (key, seq) pair. Any consumer can recompute
// them, which is what makes payload corruption observable.
inline void fill_value(std::uint8_t* out, std::uint64_t key, std::uint64_t seq) {
  std::uint64_t h = mix64(key ^ (seq * 0x9e3779b97f4a7c15ULL));
  for (std::size_t i = 0; i < kValueBytes; ++i) {
    out[i] = static_cast<std::uint8_t>(h >> ((i % 8) * 8));
    if ((i % 8) == 7) h = mix64(h + i);
  }
}

}  // namespace kv
