#include "crc64.hpp"

#include <array>

namespace kv {
namespace {

constexpr std::uint64_t kPoly = 0xC96C5795D7870F42ULL;  // reflected ECMA-182

std::array<std::uint64_t, 256> build_table() {
  std::array<std::uint64_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint64_t crc = i;
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc & 1ULL) ? ((crc >> 1) ^ kPoly) : (crc >> 1);
    }
    table[i] = crc;
  }
  return table;
}

const std::array<std::uint64_t, 256>& table() {
  static const std::array<std::uint64_t, 256> t = build_table();
  return t;
}

}  // namespace

std::uint64_t crc64(const void* data, std::size_t len, std::uint64_t seed) {
  const std::array<std::uint64_t, 256>& t = table();
  const std::uint8_t* p = static_cast<const std::uint8_t*>(data);
  std::uint64_t crc = ~seed;
  for (std::size_t i = 0; i < len; ++i) {
    crc = t[static_cast<std::uint8_t>(crc ^ p[i])] ^ (crc >> 8);
  }
  return ~crc;
}

}  // namespace kv
