// Deterministic RNG and a YCSB-style Zipfian key generator.
//
// Every generator is thread-private and explicitly seeded so that a run with a
// given (seed, thread count, op count) is reproducible.
#pragma once

#include <cmath>
#include <cstdint>

#include "kv_types.hpp"

namespace kv {

class SplitMix64 {
 public:
  explicit SplitMix64(std::uint64_t seed) : state_(seed ? seed : 0x9e3779b97f4a7c15ULL) {}

  std::uint64_t next() {
    state_ += 0x9e3779b97f4a7c15ULL;
    std::uint64_t z = state_;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
  }

  // Uniform in [0, 1).
  double next_double() { return static_cast<double>(next() >> 11) * 0x1.0p-53; }

  std::uint64_t next_below(std::uint64_t bound) { return next() % bound; }

 private:
  std::uint64_t state_;
};

// Zipfian index generator over [0, n). theta == 0 is uniform; theta -> 1 is
// heavily skewed. Follows the standard YCSB construction.
class ZipfianGenerator {
 public:
  ZipfianGenerator(std::uint64_t n, double theta, std::uint64_t seed)
      : n_(n), theta_(theta), rng_(seed) {
    zetan_ = zeta(n_, theta_);
    zeta2_ = zeta(2, theta_);
    alpha_ = 1.0 / (1.0 - theta_);
    eta_ = (1.0 - std::pow(2.0 / static_cast<double>(n_), 1.0 - theta_)) /
           (1.0 - zeta2_ / zetan_);
  }

  std::uint64_t next() {
    const double u = rng_.next_double();
    const double uz = u * zetan_;
    if (uz < 1.0) return 0;
    if (uz < 1.0 + std::pow(0.5, theta_)) return 1;
    const double v = eta_ * u - eta_ + 1.0;
    std::uint64_t idx = static_cast<std::uint64_t>(static_cast<double>(n_) * std::pow(v, alpha_));
    return idx < n_ ? idx : n_ - 1;
  }

  // Spread adjacent ranks across the key space so hot ranks do not all land in
  // the same shard.
  std::uint64_t next_key() { return mix64(next() + 1) | 1ULL; }

 private:
  static double zeta(std::uint64_t n, double theta) {
    double sum = 0.0;
    for (std::uint64_t i = 1; i <= n; ++i) sum += 1.0 / std::pow(static_cast<double>(i), theta);
    return sum;
  }

  std::uint64_t n_;
  double theta_;
  double zetan_ = 0.0;
  double zeta2_ = 0.0;
  double alpha_ = 0.0;
  double eta_ = 0.0;
  SplitMix64 rng_;
};

}  // namespace kv
