// Write-ahead log sink for evicted records.
//
// The WAL re-verifies every record it is handed: a record whose checksum does
// not match the bytes that precede it was observed in a partially published
// state, which is a correctness bug in whatever handed it over.
#pragma once

#include <atomic>
#include <cstdint>

#include "kv_types.hpp"
#include "metrics.hpp"

namespace kv {

class WalWriter {
 public:
  WalWriter();

  // Returns false when the record fails its integrity check.
  bool append(const RecordPayload& record, ThreadMetrics& m);

  std::uint64_t sealed() const { return sealed_.load(std::memory_order_relaxed); }

  // Count of records sealed into the log.
  std::atomic<std::uint64_t> sealed_;
};

}  // namespace kv
