// CRC-64/XZ (reflected ECMA-182 polynomial) used for record integrity checks.
#pragma once

#include <cstddef>
#include <cstdint>

namespace kv {

std::uint64_t crc64(const void* data, std::size_t len, std::uint64_t seed = 0);

}  // namespace kv
