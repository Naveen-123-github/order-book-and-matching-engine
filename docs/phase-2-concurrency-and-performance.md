# Phase 2: Threading model, lock-free queues and performance

## Thread layout

```
 gateway / REST threads           engine thread                        dispatcher thread
 (many producers)                 (the ONLY writer of engine state)    (fan-out)
 ---------------------   MPSC   ----------------------------   SPSC   --------------------------
 claim slot (CAS)        ====>  assign sequence               ====>  responses to clients
 fill Command in place          append to journal                    write-behind to MySQL (Phase 4)
 publish slot                   match                                market data, metrics
                                end of batch: commit + publish
```

| Class | OS / concurrency concept |
|---|---|
| `concurrent/SpscRingBuffer` | Bounded buffer (producer-consumer) with **no locks**: each counter has exactly one writer. Release/acquire ordering instead of `synchronized`. |
| `concurrent/MpscRingBuffer` | **CAS** (`compareAndSet` = `LOCK CMPXCHG`) to claim slots, per-slot sequence numbers (Vyukov queue). Lock-free progress. |
| `concurrent/PaddedSequence` | **False sharing** and cache lines: counters padded to 64 bytes. `VarHandle` memory-ordering modes. |
| `concurrent/WaitStrategy` | **Scheduling**: busy-spin vs `Thread.yield()` vs `parkNanos` (context switch). Latency vs CPU trade-off. |
| `concurrent/ConsumerThread` | Dedicated platform thread per critical consumer; clean shutdown drains the queue. |
| `engine/EngineProcessor` | **Single-writer principle**, sequencing, write-ahead journaling, **group commit** at `endOfBatch`. |
| `engine/OutputPublisher` | **Backpressure**: if the output ring is full the engine waits instead of dropping or growing memory. Outputs are held until the journal commit (no ack for non-durable work). |
| `util/OrderPool` | **Memory management**: slab-style free list, no garbage on the hot path. |

### Why the memory ordering is correct (SPSC)
1. Producer writes the slot fields, then `tail.setRelease(seq + 1)`.
2. Consumer reads `tail.getAcquire()`. Release/acquire creates a *happens-before* edge: every write before the
   release is visible after the acquire. So the consumer never sees a half-written slot.
3. Consumer finishes the slots, then `head.setRelease(n)`. The producer reads `head.getAcquire()` before reusing
   a slot, so it never overwrites an event that is still being read.
4. No CAS is needed because no counter has two writers.

## Measured results

Environment: cloud container, 4 vCPU Intel Xeon @ 2.30 GHz (shared, no core isolation), OpenJDK 21.0.13.
**These numbers come from that container; rerun `scripts/bench.sh` on your own machine and use your numbers.**
Shared vCPUs make tail latencies (p99.9 and above) noisy here.

### Single-thread matching cost (JMH, avg ns per command, 100k-command realistic stream, pool off)
| Book | ns/command |
|---|---|
| TreeMap levels | 97.3 ± 6.7 |
| Array levels | 72.8 ± 18.3 |

### Per-command latency, 5M commands, timed one by one (`BookLatencyHarness`, G1, 2 GB heap)
| Book | Pool | p50 | p99 | p99.9 | Throughput | Bytes allocated / cmd | GCs |
|---|---|---|---|---|---|---|---|
| Tree | off | 277 ns | 1,045 ns | 1,967 ns | 2.52 M/s | 67.9 | 3 (44 ms) |
| Tree | on | 241 ns | 833 ns | 1,428 ns | 3.10 M/s | 2.0 | 0 |
| Array | off | 161 ns | 794 ns | 1,402 ns | 3.66 M/s | 66.9 | 3 (45 ms) |
| Array | on | 187 ns | 817 ns | 1,395 ns | 3.48 M/s | 1.3 | 0 |

Takeaways:
* The **pool** removes ~97% of allocation and every GC from the run. Its effect on the median is small; its value
  is in the tail (no GC pauses).
* The **array book** beats the tree on the median (no tree walk, no boxed `Long` keys).
* The remaining ~1-2 bytes/cmd come from the order-id hash map resizing as the book grows, and (tree) TreeMap entries.

### Garbage collectors, pool off, array book, 4 GB heap
| GC | p99 | p99.9 | max (worst pause seen by a command) |
|---|---|---|---|
| G1 | 772 ns | 1,303 ns | 25.1 ms |
| ZGC (generational) | 1,435 ns | 2,631 ns | 3.9 ms |
| Parallel | 1,426 ns | 3,161 ns | 545.8 ms |

ZGC does its work concurrently, so its worst pause is small, but its load barriers make every operation a
little slower (higher p99). Parallel GC is a single stop-the-world collector: great throughput, terrible max.
The real fix is not choosing a collector but **not producing garbage** (the pool).

### Queue hand-off between two threads (JMH, events actually transferred per microsecond)
| Queue | Transferred / us |
|---|---|
| SpscRingBuffer | 11.4 ± 6.8 |
| MpscRingBuffer (1 producer, pays for CAS) | 9.2 ± 6.5 |
| ArrayBlockingQueue (lock + condition variables + boxing) | 6.9 ± 1.0 |

### End-to-end through both rings (200k commands/s for 8 s, coordinated-omission corrected)
| Wait strategy | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|
| BUSY_SPIN | 2.57 us | 3.41 us | 45.6 us | 669 us |
| YIELDING | 2.05 us | 2.90 us | 529.9 us | 4,174 us |
| PARKING | 2.28 us | 3.77 us | 237.7 us | 3,082 us |

Busy-spinning keeps the tail lowest because a thread that never sleeps never pays a wake-up. With three
spinning threads on four shared vCPUs, the OS still preempts them, which is what the p99.9 shows. On a real
low-latency box you would isolate cores (`isolcpus`, `taskset`) and pin the engine thread.

## How to measure it yourself
```
scripts/bench.sh          # everything, results in bench-results/
scripts/bench.sh quick    # shorter JMH runs
```

## Interview questions this phase prepares you for
* *What is false sharing and how did you avoid it?*
* *Why does an SPSC queue need no CAS? Why does MPSC need one?*
* *What do acquire and release mean? What is a happens-before edge?* What does `volatile` add on top (sequential consistency, StoreLoad fence)?
* *Lock-free vs wait-free vs blocking.* The MPSC claim loop is lock-free, not wait-free: a producer can retry forever in theory.
* *What is coordinated omission and how did you correct for it?*
* *Why report p99 and not the average?*
* *How do you stop a slow consumer from crashing the engine?* Bounded queues + backpressure; never an unbounded queue (that just moves the problem into an OutOfMemoryError).
* *G1 vs ZGC vs Parallel?* Use the table above.
* *Why not one thread per order / a thread pool for matching?* Ordering, determinism and locking costs; shard by symbol instead.
