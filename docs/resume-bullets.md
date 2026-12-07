# Resume bullets (every number is from a measured run; rerun on your own machine and update before using)

**Low-latency stock exchange engine — Java 21, MySQL, Docker, AWS** · github.com/Naveen-123-github/order-book-and-matching-engine
- Built a price-time-priority matching engine (LIMIT/MARKET/IOC/FOK, cancel/modify) verified against a reference
  implementation on 600k random commands; 73 ns/op (JMH), p99 < 1 µs, 3.7M orders/s on one core, near-zero
  allocation via object pooling (68 → 2 bytes/command).
- Designed a lock-free threading pipeline (SPSC/MPSC ring buffers, VarHandle memory ordering, cache-line padding):
  2.6 µs p50 end-to-end at 200k commands/s; compared wait strategies and GCs (ZGC max pause 3.9 ms vs 546 ms Parallel).
- Wrote a CRC-checked write-ahead journal with group commit (20–46 commands per fsync), snapshots and recovery;
  repeated kill -9 tests recover the exact state, including torn writes.
- Modelled settlement in MySQL as a double-entry ledger: write-behind batching (~29k events/s), set-based settlement
  7.6× faster than row-by-row, deadlock-free lock ordering, isolation-level and indexing experiments (up to 341×).
- Found and fixed three durability bugs by crashing the full system under load (checkpoint on a batch boundary,
  log compaction ahead of a lagging consumer); after the fixes, 479k trades across 3 crashes with zero loss.
- Shipped as a service: NIO TCP gateway (p50 41 µs at 50k msgs/s), REST/WebSocket API, Prometheus/Grafana,
  Docker Compose, GitHub Actions CI and Terraform for AWS.
