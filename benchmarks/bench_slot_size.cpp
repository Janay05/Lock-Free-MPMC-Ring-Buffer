// Slot-size ablation: 16, 32 and 64-byte slots for a uint64_t payload.
//
// 64-byte slots keep neighbouring slots on separate cache lines, so a producer
// writing slot i never invalidates the line a consumer is reading for slot i-1.
// Smaller slots pack 4 (16 B) or 2 (32 B) slots per line: less memory traffic
// per item, but neighbouring operations can share a line. This measures which
// effect wins for single-item and bulk (64-item) transfers, 1P1C and 4P4C.
// Every run checks that the consumers received exactly the items sent.
#include "bench_util.hpp"
#include "mpmc/ring_buffer.hpp"

#include <cstdio>
#include <memory>
#include <thread>
#include <vector>

namespace {

constexpr std::size_t kCapacity = 4096;
constexpr std::size_t kBatch = 64;

template <std::size_t SlotAlign>
using Queue = mpmc::RingBuffer<uint64_t, kCapacity, SlotAlign>;

// Returns million items per second. Producers send values 1..per_producer;
// consumers sum what they receive and the total is checked.
template <std::size_t SlotAlign>
double run(std::size_t producers, std::size_t consumers, bool bulk, uint64_t per_producer) {
    auto q = std::make_unique<Queue<SlotAlign>>();
    const uint64_t total = per_producer * producers;
    std::atomic<uint64_t> received{0}, sum{0};
    bench::StartGate gate(producers + consumers);
    std::vector<std::thread> threads;

    for (std::size_t p = 0; p < producers; ++p) {
        threads.emplace_back([&, p] {
            bench::setup_thread(p);
            gate.arrive();
            uint64_t buf[kBatch];
            for (uint64_t v = 1; v <= per_producer;) {
                if (bulk) {
                    std::size_t n = 0;
                    for (; n < kBatch && v + n <= per_producer; ++n) buf[n] = v + n;
                    std::size_t off = 0;
                    while (off < n) {
                        std::size_t sent = q->try_enqueue_bulk(buf + off, n - off);
                        if (sent == 0) mpmc::cache::cpu_relax();
                        off += sent;
                    }
                    v += n;
                } else {
                    while (!q->try_enqueue(v)) mpmc::cache::cpu_relax();
                    ++v;
                }
            }
        });
    }
    for (std::size_t c = 0; c < consumers; ++c) {
        threads.emplace_back([&, c] {
            bench::setup_thread(producers + c);
            gate.arrive();
            uint64_t buf[kBatch], local_sum = 0, local_n = 0;
            while (received.load(std::memory_order_relaxed) < total) {
                std::size_t got = 0;
                if (bulk) {
                    got = q->try_dequeue_bulk(buf, kBatch);
                } else if (q->try_dequeue(buf[0])) {
                    got = 1;
                }
                if (got == 0) { mpmc::cache::cpu_relax(); continue; }
                for (std::size_t i = 0; i < got; ++i) local_sum += buf[i];
                local_n += got;
                received.fetch_add(got, std::memory_order_relaxed);
            }
            sum.fetch_add(local_sum);
            (void)local_n;
        });
    }
    for (auto& t : threads) t.join();
    const double secs = gate.seconds_since_open();

    const uint64_t expect = producers * (per_producer * (per_producer + 1) / 2);
    if (received.load() != total || sum.load() != expect) {
        std::fprintf(stderr, "FATAL: lost or duplicated items (slot %zu B)\n", SlotAlign);
        std::abort();
    }
    return static_cast<double>(total) / secs / 1e6;
}

template <std::size_t SlotAlign>
void row(const char* name, std::size_t p, std::size_t c, bool bulk, uint64_t per_producer) {
    auto s = bench::repeat([&] { return run<SlotAlign>(p, c, bulk, per_producer); });
    std::printf("  %-22s %3zu B slots: %s M items/s\n", name, SlotAlign, bench::format(s).c_str());
    std::fflush(stdout);
}

void workload(const char* name, std::size_t p, std::size_t c, bool bulk, uint64_t per_producer) {
    row<64>(name, p, c, bulk, per_producer);
    row<32>(name, p, c, bulk, per_producer);
    row<16>(name, p, c, bulk, per_producer);
    std::printf("\n");
}

}  // namespace

int main() {
    std::printf("Slot-size ablation, capacity %zu, uint64_t payload, %zu runs each (median [min-max])\n",
                kCapacity, bench::kThroughputRuns);
    bench::print_host();
    workload("1P1C single item", 1, 1, false, 10'000'000);
    workload("1P1C bulk 64", 1, 1, true, 50'000'000);
    workload("4P4C single item", 4, 4, false, 2'500'000);
    workload("4P4C bulk 64", 4, 4, true, 10'000'000);
    return 0;
}
