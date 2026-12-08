# Bounded MPMC Ring Buffer

[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)](https://en.cppreference.com/w/cpp/20)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A header-only C++20 implementation and performance study of Dmitry Vyukov's bounded multi-producer multi-consumer queue, with inline payload storage (up to 56 bytes), CRTP full/empty policies and batch operations that claim many slots with one CAS.

**Progress guarantee:** the queue uses no locks but is not strictly lock-free. A thread preempted between claiming a slot and publishing it stalls the threads that need that slot. See [DESIGN.md](DESIGN.md).

## Results

Intel Core i7-14700HX, Windows 11 (Balanced power plan, AC power), GCC 13.1, `-O3 -march=native`. Each thread is pinned to a different physical P-core at time-critical priority; a benchmark aborts if pinning fails. Every run prints the estimated core clock, which was 5.1-5.2 GHz in both sessions below. Raw output of two full sessions is in [`benchmarks/results/`](benchmarks/results/).

The core clock matters: an earlier set of results, taken with the cores at about 3.8 GHz, gave noticeably different numbers. Figures from sessions at different clocks are not comparable.

### One-way latency, one producer to one consumer

Queue kept near empty; 10 runs of 50,000 samples. Median of the per-run percentiles in ns, shown as session 1 / session 2. Figures include about 12 ns of timer overhead.

| Queue | p50 | p99 | p99.9 |
|---|---|---|---|
| **this queue** | 118 / 118 | 131 / 138 | 149 / 145 |
| rigtorp::MPMCQueue | 83 / 86 | 98 / 107 | 131 / 135 |
| rigtorp::SPSCQueue | 72 / 69 | 93 / 93 | 118 / 121 |
| moodycamel::ConcurrentQueue | 187 / 201 | 368 / 375 | 569 / 625 |
| std::mutex + std::deque (polled) | 472 / 472 | 750 / 861 | 2888 / 2777 |

* This queue's median handoff is about 30-35 ns slower than rigtorp's MPMC queue and about 45-50 ns slower than rigtorp's SPSC queue, consistently across runs and sessions. The cause has not been investigated.
* Every queue saw worst-case outliers of 27-170 µs on this non-isolated system.

### Throughput with several producers and consumers

Millions of items per second, median of 11 runs, session 1 / session 2. 8-byte payload, 2 million items per run. Each consumer takes a fixed share of the items and counts them locally, so the harness adds no shared state, and every run checks a checksum of what was received.

| Queue | 2P:2C | 4P:4C |
|---|---|---|
| **this queue** | 12.4 / 17.8 | 8.8 / 10.9 |
| rigtorp::MPMCQueue | 14.4 / 14.4 | 15.4 / 12.3 |
| moodycamel::ConcurrentQueue | 97.6 / 92.2 | 165 / 151 |
| std::mutex + std::deque | 25.7 / 24.6 | 21.6 / 20.9 |

* **Under contention this queue is slow by default.** At 4P:4C it is behind rigtorp, behind a mutex and 14-19x behind moodycamel. About 70% of its CAS attempts fail at 4P:4C.
* **Backoff changes that substantially** (next section).
* An earlier version of this harness made every consumer increment one shared counter per item. That added a contended cache line to every queue and hid most of moodycamel's lead; those figures have been withdrawn.

### Exponential backoff after a failed CAS

The last template parameter caps the number of pauses between retries (default 1). Throughput in M items/s, median of 11 interleaved runs, session 1 / session 2:

| Max pauses | 1 | 4 | 16 | 64 | 256 | 1024 |
|---|---|---|---|---|---|---|
| 2P:2C | 16.9 / 12.2 | 22.9 / 15.8 | 34.0 / 21.5 | 43.9 / 63.9 | 44.8 / 81.4 | 47.5 / 84.9 |
| 4P:4C | 11.6 / 7.5 | 13.4 / 8.3 | 19.0 / 13.4 | 44.7 / 33.3 | 53.4 / 53.8 | 66.9 / 65.7 |

* A cap of 1024 raises 4P:4C throughput about 6-9x, to around 66 M/s. That is ahead of rigtorp and the mutex but still behind moodycamel.
* So most of the contended cost is retry pressure on `head_` and `tail_`, not the slot handoff itself.
* **Not yet measured:** what long backoff does to latency and fairness. A thread that backs off for 1024 pauses waits roughly 30 µs, and high throughput may come from threads taking turns in long bursts. Until that is measured, the default stays at 1.

```cpp
mpmc::RingBuffer<uint64_t, 4096, 64, 64, /*MaxBackoff=*/1024> queue;
```

Reproduce with `./build/bench_backoff`.

### One producer, one consumer: the result depends on the run

With an unpaced producer and consumer, a run does not settle at one speed. It falls into a steady state and keeps it for the whole run, and throughput differs several-fold between those states. So there is no single 1P:1C figure for any of these queues. `bench_comparison` runs the five queues interleaved, 20 million items per run, and records the mean queue occupancy the consumer saw (capacity 1024):

| Queue | Typical run | Slow runs |
|---|---|---|
| **this queue** | 116-120 M/s, 10 of 22 runs | 26-52 M/s, 9 of 22 runs (3 more at 80-90) |
| rigtorp::MPMCQueue | 83-85 M/s at occupancy 33-52, 15 of 22 runs | 22-51 M/s, 7 of 22 runs, 6 of them at occupancy 189-1020 |
| rigtorp::SPSCQueue | 50-73 M/s at occupancy 12-34, 18 of 22 runs | none; instead 4 faster runs at 78-126 M/s, occupancy 35-48 |

* rigtorp's SPSC queue is mostly *slower* here than the MPMC queues. When the consumer keeps the queue nearly empty, it reads the same cache lines the producer is writing, and the two cores pass lines back and forth. In a separate test, runs where its queue happened to stay nearly full reached 420-490 M/s.
* For this queue, occupancy does not separate fast runs from slow ones (slow runs ranged from 6 to 1015), so the cause of its slow runs is not yet known.
* Batching avoids the problem: one CAS per 32 items gives 357-360 M/s, against 211-256 M/s for moodycamel's bulk API. rigtorp has no batch API, so its batch figures (47-85 M/s) are loops of single-item calls.
* With more than one producer and consumer, contention on the shared indices dominates and runs are far more consistent.

### Ablations (this queue, p50 one-way, session 1 / session 2)

| Variant | p50 ns |
|---|---|
| Consumer busy-polls | 111 / 111 |
| Consumer executes `pause` while polling | 111 / 111 |
| 64-byte slots, 64-byte index separation | 99 / 111 |
| 64-byte slots, 128-byte index separation | 78 / 111 |
| 128-byte slots, 128-byte index separation | 82 / 111 |

No variant was consistently better. Lower figures in one session did not repeat in the other, and these variants run one after another rather than interleaved, so drift could explain the differences. An earlier session at a lower core clock favoured `pause` and 128-byte slots; that has not reproduced.

### Slot size: 64 bytes vs compact (`CompactRingBuffer`)

Each default slot fills a whole 64-byte line, even for an 8-byte payload. `CompactRingBuffer<T>` is the same queue with the smallest power-of-two slot that holds the sequence plus `T`: 16 bytes for a `uint64_t` or pointer, 32 bytes for a 24-byte message. `bench_slot_size` compares 64, 32 and 16-byte slots, with capacity 4096 and a `uint64_t` payload, over 11 runs each. Every run checks that each item arrived exactly once.

| Throughput, M items/s (median, Windows / WSL2) | 64 B | 32 B | 16 B |
|---|---|---|---|
| 1P:1C, single items | 15.5 / 15.0 | 14.4 / 16.6 | 51.7 / 58.1 |
| 1P:1C, bulk 64 | 306 / 347 | 335 / 382 | 510 / 473 |
| 4P:4C, single items | 6.8 / 7.5 | 6.4 / 7.3 | 7.0 / 7.3 |
| 4P:4C, bulk 64 | 149 / 130 | 237 / 204 | 332 / 271 |

* **16-byte slots were faster or equal in every case.** With 64-byte slots, each item costs a cache-line transfer between cores; with 16-byte slots one transfer carries four items.
* **4P:4C single items are the same with all three sizes.** Contention on `head_` and `tail_` dominates there, as in the scaling results above.
* **Paced one-way latency was not worse.** It was measured with the 24-byte latency message, so the compact slot is 32 bytes (`bench_pinned padding`, Config 4). In three sessions, 32-byte slots gave a p50 of 104 / 101 / 101 ns, against 125 / 125 / 115 ns for 64-byte slots, with an equal p99. These configurations run one after another, so I claim only "not worse", not "faster".
* **In a real pipeline:** in [itch-book](https://github.com/Janay05/itch-book), 16-byte slots made the NASDAQ ITCH pipeline 22% faster with one consumer thread.

Results: `benchmarks/results/i7-14700hx-*-slotsize-run1.txt` and `i7-14700hx-win11-padding32-*.txt`.

Measured primitive costs (p50, including about 12 ns of timer overhead): `pause` 43 ns (about 165 core cycles), `std::this_thread::yield()` 69-73 ns.

### Limitations

* Windows only, with no core isolation. There are no bare-metal Linux measurements yet.
* One machine. AArch64 is cross-compiled in CI but has not been run on ARM hardware.
* The core clock is estimated, not controlled. Turbo and power management can still change it during a session.
* Latency is measured with paced traffic; it says nothing about latency under load.
* Only the 1P:1C comparison and the backoff sweep interleave their configurations. The other tests run each configuration as a block.
* The latency histogram has coarse (6-12%) buckets and reports each bucket's lower bound.
* In the rigtorp SPSC latency pass the end timestamp is taken before the payload is copied out, which slightly favours it.

---

## Architectural Principles

```
  Producer Core 0  ───┐                                ┌───  Consumer Core 4
  Producer Core 1  ───┼──> [  Bounded MPMC Ring  ] ───┼──>  Consumer Core 5
  Producer Core 2  ───┘       (Power-of-2 Sized)      └───  Consumer Core 6
```

### 1. 64-Byte Cache Line Isolation & Inline Payload Storage
On modern x86-64 and ARM64 architectures, the L1 data cache operates in 64-byte lines. If multiple cores write to distinct variables located on the same 64-byte line, hardware coherency protocols (MESI/MOESI) invalidate the line back and forth across cores (false sharing ping-pong).
* **Dual-Mode Slot Architecture (`slot.hpp`)**:
  * **By-Value Inline Mode ($T \le 56$ bytes)**: Payloads up to 56 bytes (such as financial orders, tick events, or 64-bit timestamps) are stored directly inside the slot padding. This eliminates the second cache miss entirely:
    ```
    ┌─────────────────────────────────────────────────────────────┐
    │  Byte 0–7   │  sequence  │  atomic<size_t>   (8 bytes)      │
    │  Byte 8–N   │  value     │  T                (sizeof(T) B)  │
    │  Byte N–63  │  padding   │  char[56 - sizeof(T)]            │
    └─────────────────────────────────────────────────────────────┘
                  Total: 8 + sizeof(T) + Pad = exactly 64 bytes
    ```
  * **Pointer + Pool Mode ($T > 56$ bytes)**: For large, variable, or polymorphic objects, the queue stores `T*` pointers paired with `ObjectPool<T>` pre-allocated slab memory.
  * **Measured trade-off:** the false sharing this padding prevents did not show up in any benchmark here, and the padding cost throughput. `CompactRingBuffer` packs the slots (see *Slot size* above).
* **Independent `head_` and `tail_`**: Producers contend on `head_` and consumers contend on `tail_`. They reside on distinct 64-byte cache lines separated by trailing padding (`char pad[56]`) to eliminate false sharing between enqueue and dequeue workers.

### 2. Dmitry Vyukov Sequence Ticket Handshake
Instead of locking a global mutex or relying on a centralized counter, synchronization is governed by an atomic `sequence` ticket embedded in every slot:
* **Initial State**: Slot $i$ holds `sequence = i`.
* **Producer Handshake**: Producer checks if `slot->sequence == pos`. Upon atomic CAS claim of `head_`, it writes `slot->value` and executes a `release` store on `sequence = pos + 1` (synchronizes-with consumer acquire load).
* **Consumer Handshake**: Consumer checks if `slot->sequence == pos + 1`. Upon atomic CAS claim of `tail_`, it reads `slot->value` and executes a `release` store on `sequence = pos + Capacity` (synchronizes-with subsequent lap producer acquire load).
* **Why `pos + Capacity` instead of `pos + 1`?**: Incrementing by `pos + Capacity` acts as a generation sentinel. It ensures that producers on generation $N+1$ cannot write into a slot until generation $N$ consumers have completely finished reading and released it. 64-bit monotonic sequences prevent ABA wrap-around under all practical operational horizons.

### 3. Spin-Wait Hints
Waiting loops stay in user space and issue `_mm_pause` on x86-64, `yield` on AArch64 and `nop` on RISC-V.

### 4. Static Polymorphism (CRTP) Over Virtual Functions
Zero virtual functions, zero vtable pointers, and zero runtime branch indirections. Queue overflow/underflow policies are resolved at compile time:
* `RingBuffer<T, Cap>`: **Drop policy** (non-blocking, returns `false` immediately on full/empty).
* `SpinningRingBuffer<T, Cap>`: **Spin-wait policy** (spins with `cpu_relax()` backoff until space/item appears).
* *(Note: An overwrite-oldest policy was evaluated and intentionally removed because evicting the queue tail from concurrent producers introduces an unresolvable multi-producer race condition against concurrent consumers).*

### 5. Slab Object Pool Architecture (`pool.hpp`)
When transferring large payloads ($>56$ bytes), heap allocations (`new Order()`) in trading loops introduce allocator lock contention. `ObjectPool<T, Capacity>` pre-allocates contiguous memory at initialization and manages available slots through an internal ring buffer of pointers (`RingBuffer<T*, Capacity>`), achieving zero allocations on the hot path.

---

## Code Examples

### 1. Basic Enqueue and Dequeue (Inline By-Value Storage)
```cpp
#include "mpmc/ring_buffer.hpp"
#include <iostream>

struct MarketOrder {
    uint64_t order_id;
    double price;
    uint32_t qty;
    uint32_t venue_id;
};
static_assert(sizeof(MarketOrder) <= 56, "MarketOrder fits inline in 64B slot");

// Queue holds MarketOrder by value directly inside the 64-byte slots.
mpmc::RingBuffer<MarketOrder, 1024> queue;

MarketOrder order{1001, 150.25, 50, 1};

// Non-blocking try_enqueue (returns false immediately if queue is full)
if (queue.try_enqueue(order)) {
    // Successfully published (copied directly into slot inline storage)
}

// Non-blocking try_dequeue (returns false immediately if queue is empty)
MarketOrder received{};
if (queue.try_dequeue(received)) {
    std::cout << "Received Order ID: " << received.order_id 
              << " @ Price: " << received.price << "\n";
}
```

### 2. Zero-Allocation Pipeline with ObjectPool (Large Payloads)
```cpp
#include "mpmc/ring_buffer.hpp"
#include "mpmc/pool.hpp"

struct MassivePayload {
    char payload[256];
    uint64_t sequence;
};

// Pre-allocate 4096 objects in contiguous slab memory at startup
mpmc::ObjectPool<MassivePayload, 4096> pool;
mpmc::SpinningRingBuffer<MassivePayload*, 4096> queue;

// Producer Thread (Zero Malloc)
MassivePayload* obj = pool.acquire(); // Non-locking pop from pool slab
if (obj) {
    obj->sequence = 42;
    queue.enqueue(obj);                // Spin-wait publish pointer (SpinningRingBuffer policy)
}

// Consumer Thread (Zero Free)
MassivePayload* processed = queue.dequeue(); // Spin-wait dequeue
// ... process trade ...
pool.release(processed);               // Return to slab free-list for immediate reuse
```

### 3. High-Throughput Bulk Operations
```cpp
// Claim and publish up to 32 slots in a SINGLE atomic CAS
MarketOrder batch[32];
// ... populate batch ...
size_t enqueued = queue.try_enqueue_bulk(batch, 32);

// Pull up to 32 slots in a SINGLE atomic CAS
MarketOrder out_batch[32];
size_t dequeued = queue.try_dequeue_bulk(out_batch, 32);
```

### 4. Hardware Core Pinning & Contention Telemetry
```cpp
#include "mpmc/affinity.hpp"
#include "mpmc/stats.hpp"
#include <iostream>

// Pin current thread to physical Core 2 with real-time priority
mpmc::affinity::pin_current_thread_to_core(2);
mpmc::affinity::set_current_thread_priority_critical();

// Track thread-local CAS collision ratios without cross-thread cache thrashing
mpmc::QueueStats my_stats;
queue.try_enqueue(order, my_stats);

std::cout << "CAS Contention Ratio: " << my_stats.enqueue_contention_ratio() << "%\n";
```

---

## Verification

* Multi-threaded tests check that items arrive exactly once. The checks stay active in Release builds (`tests/check.hpp`).
* On Linux, CMake also builds both test suites with ThreadSanitizer. TSan only sees the interleavings that occur, so a clean run is not a proof of correctness.
* On some recent Linux kernels TSan aborts with `unexpected memory mapping`; run it as `setarch -R ctest`.

---

## File Structure

```
mpmc-ring-buffer/
├── CMakeLists.txt              # Build configuration & FetchContent for baselines
├── README.md                   # Technical documentation & benchmarks
├── .github/
│   └── workflows/
│       └── ci.yml              # CI: GCC, Clang, ThreadSanitizer (TSan), ARM64 cross-compile
├── include/
│   └── mpmc/
│       ├── ring_buffer.hpp     # Vyukov core, batch operations, CRTP policies
│       ├── pool.hpp            # Slab object pool (zero dynamic allocation)
│       ├── slot.hpp            # 64-byte isolated slot layout (by-value inline & pointer)
│       ├── cache.hpp           # Hardware intrinsics (_mm_pause, yield, prefetch, RDTSC)
│       ├── backoff.hpp         # Pure user-space spin-wait backoff
│       ├── affinity.hpp        # Core pinning & real-time thread priority helpers
│       ├── stats.hpp           # Thread-isolated CAS collision metrics
│       └── histogram.hpp       # O(1) atomic log-linear latency histogram
├── benchmarks/
│   ├── bench_pinned.cpp        # Latency, ablations, contention, batching
│   ├── bench_comparison.cpp    # Baseline comparison (rigtorp, moodycamel, mutex)
│   ├── bench_backoff.cpp       # CAS backoff sweep
│   ├── bench_util.hpp          # TSC calibration, core pinning, repeated runs
│   └── results/                # Raw output behind the tables above
└── tests/
    ├── CMakeLists.txt          # Test executable definitions & TSan targets
    ├── check.hpp               # Assertion that survives -DNDEBUG
    ├── test_unit.cpp           # Unit and concurrency tests
    └── test_stress.cpp         # Wrap-around and timing-jitter stress tests
```

---

## Building and Running

### Prerequisites
* A C++20 compiler: GCC or Clang (CI uses GCC 12 and Clang 15). MSVC is not supported.
* CMake 3.20 or newer.

### Build Instructions
```bash
# Clone the repository
git clone https://github.com/Janay05/Lock-Free-MPMC-Ring-Buffer.git
cd Lock-Free-MPMC-Ring-Buffer

# Configure and compile with native host optimizations
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
```

### Running Tests and Benchmarks
```bash
# Run the unit tests
./build/tests/unit_tests

# Run the multi-threaded chaos & wrap-around stress tests
./build/tests/stress_tests

# Run the core-pinned physical latency benchmark
./build/bench_pinned

# Run the comparative baseline benchmark suite
./build/bench_comparison
```

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
