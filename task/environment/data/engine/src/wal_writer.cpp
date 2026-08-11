#include "wal_writer.hpp"

#include "crc64.hpp"

namespace kv {

WalWriter::WalWriter() { sealed_.store(0, std::memory_order_relaxed); }

bool WalWriter::append(const RecordPayload& record, ThreadMetrics& m) {
  const std::uint64_t computed = crc64(&record, kRecordCrcSpan);
  if (computed != record.crc || record.value_len != kValueBytes) {
    m.crc_errors++;
    return false;
  }
  std::uint8_t expected[kValueBytes];
  fill_value(expected, record.key, record.seq);
  for (std::size_t i = 0; i < kValueBytes; ++i) {
    if (expected[i] != record.value[i]) {
      m.crc_errors++;
      return false;
    }
  }
  m.wal_bytes += sizeof(RecordPayload);
  sealed_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

}  // namespace kv
