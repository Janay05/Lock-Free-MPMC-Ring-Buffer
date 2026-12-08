#pragma once

#include "mpmc/affinity.hpp"
#include "mpmc/cache.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

namespace bench {

inline constexpr std::size_t kThroughputRuns = 11;

// TSC period measured against steady_clock over 500 ms.
inline double ns_per_tick() {
    static const double value = [] {
        using clock = std::chrono::steady_clock;
        const auto t0 = clock::now();
        const uint64_t c0 = mpmc::cache::rdtsc_start();
        while (clock::now() - t0 < std::chrono::milliseconds(500)) {}
        const uint64_t c1 = mpmc::cache::rdtsc_end();
        const auto t1 = clock::now();
        return std::chrono::duration<double, std::nano>(t1 - t0).count() / static_cast<double>(c1 - c0);
    }();
    return value;
}

// Pin to a distinct physical core. Hosts with too few cores (CI runners) wrap
// around and say so, since their numbers are not meaningful.
inline void pin(std::size_t index) {
    static const std::size_t cores = mpmc::affinity::physical_core_cpus().size();
    if (cores == 0) return;
    if (index >= cores) {
        static std::atomic<bool> warned{false};
        if (!warned.exchange(true)) {
            std::fprintf(stderr, "WARNING: only %zu physical cores; threads share cores, results invalid\n", cores);
        }
    }
    if (!mpmc::affinity::pin_current_thread_to_physical_core(static_cast<uint32_t>(index % cores))) {
        std::fprintf(stderr, "FATAL: could not pin thread to physical core %zu\n", index % cores);
        std::abort();
    }
}

// Raise the calling thread's priority. Failure (e.g. SCHED_FIFO without
// privileges on Linux) does not invalidate results outright, but is reported.
inline void prioritize() {
    if (!mpmc::affinity::set_current_thread_priority_critical()) {
        static std::atomic<bool> warned{false};
        if (!warned.exchange(true)) {
            std::fprintf(stderr, "WARNING: could not raise thread priority; expect more noise\n");
        }
    }
}

// Pin, then prioritize.
inline void setup_thread(std::size_t index) {
    pin(index);
    prioritize();
}

// Core clock of the calling thread's core, estimated from a chain of dependent
// 64-bit multiplies (3-cycle latency on Intel and AMD cores) timed with the TSC.
// The TSC runs at a fixed rate, so results taken at different core clocks are
// not comparable; print it per run. (Add-immediate chains are unsuitable: recent
// Intel cores execute several per cycle.)
inline double core_ghz() {
#if defined(MPMC_ARCH_X86)
    constexpr uint64_t kIters = 10'000'000; // 10 dependent imuls per iteration
    const uint64_t t0 = mpmc::cache::rdtsc_start();
    uint64_t n = kIters, acc = 3;
    __asm__ volatile(
        "1:\n\t"
        "imul %1, %1\n\timul %1, %1\n\timul %1, %1\n\timul %1, %1\n\timul %1, %1\n\t"
        "imul %1, %1\n\timul %1, %1\n\timul %1, %1\n\timul %1, %1\n\timul %1, %1\n\t"
        "dec %0\n\tjnz 1b"
        : "+r"(n), "+r"(acc));
    const uint64_t t1 = mpmc::cache::rdtsc_end();
    return 30.0 * kIters / (static_cast<double>(t1 - t0) * ns_per_tick());
#else
    return 0.0;
#endif
}

inline void print_host() {
    std::printf("Physical cores available (logical CPU ids):");
    for (uint32_t cpu : mpmc::affinity::physical_core_cpus()) std::printf(" %u", cpu);
    std::printf("\nMeasured TSC period: %.6f ns/tick (%.4f GHz)\n", ns_per_tick(), 1.0 / ns_per_tick());
    for (std::size_t core : {std::size_t{0}, std::size_t{1}}) {
        pin(core);
        std::printf("Estimated clock of physical core %zu: %.2f GHz\n", core, core_ghz());
    }
    std::printf("\n");
    std::fflush(stdout);
}

// All workers spin here; the last to arrive timestamps and releases them, so
// thread creation is outside the timed region.
struct StartGate {
    explicit StartGate(std::size_t n) : parties(n) {}
    void arrive() {
        if (arrived.fetch_add(1, std::memory_order_acq_rel) + 1 == parties) {
            start = std::chrono::steady_clock::now();
            open.store(true, std::memory_order_release);
        }
        while (!open.load(std::memory_order_acquire)) mpmc::cache::cpu_relax();
    }
    // Call only after joining the workers.
    double seconds_since_open() const {
        return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    }
    const std::size_t parties;
    std::atomic<std::size_t> arrived{0};
    std::atomic<bool> open{false};
    std::chrono::steady_clock::time_point start{};
};

struct Summary {
    double median{0}, min{0}, max{0};
};

template <typename Fn>
Summary repeat(Fn&& run) {
    std::vector<double> v;
    for (std::size_t i = 0; i < kThroughputRuns; ++i) v.push_back(run());
    std::sort(v.begin(), v.end());
    return {v[v.size() / 2], v.front(), v.back()};
}

inline std::string format(const Summary& s) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%.1f [%.1f-%.1f]", s.median, s.min, s.max);
    return buf;
}

} // namespace bench
