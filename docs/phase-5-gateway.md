# Phase 5: TCP order gateway (Java NIO) and load generator

## What was built
* `Protocol`: length-prefixed binary frames (login, new order, cancel, modify; acks, rejects, fills, cancels).
* `GatewayServer`: one I/O thread multiplexing every connection with a `Selector` (epoll), routing engine
  events back to the session that owns each order.
* `GatewayClient`: small blocking client. `LoadGenerator`: paced multi-connection load test over real TCP.
* `GatewayMain`: engine + gateway without a database, for load tests.

## OS / networking concepts and where they are

| Concept | Where |
|---|---|
| **I/O multiplexing** (select/poll/epoll) | `GatewayServer.run`: one thread, non-blocking sockets, `selector.select()` |
| **TCP is a byte stream** -> framing | `processFrames`: a read can return half a frame or several; partial frames stay in the buffer (`compact()`). Tested by sending a frame one byte per write. |
| **Partial writes** | `flush`: `write()` may send only part of the buffer when the socket send buffer is full; then we register `OP_WRITE` and finish later |
| **TCP flow control as backpressure** | if the engine's input ring is full we stop consuming bytes; the kernel receive buffer fills, the advertised window drops to 0 and the client's `send()` blocks. Nothing is dropped. |
| **Slow consumer protection** | per-session outbound buffer with a high-water mark (stop reading that client) and a hard limit (disconnect it) |
| **Nagle's algorithm** | `TCP_NODELAY` on both ends, so 30-byte orders are not held back to be coalesced |
| **Listen backlog** | `bind(addr, 1024)`: completed handshakes waiting for `accept()` |
| **Lost wake-up / memory fences** | `onEvent` vs `run`: "publish then check sleeping" vs "set sleeping then check queue" is Dekker's pattern and needs a StoreLoad fence on both sides (`getAndSet`, `VarHandle.fullFence`) or a wake-up can be lost |
| **Direct buffers** | session buffers are off-heap, so the kernel copies straight from them |
| **Thread confinement** | sessions, routes and buffers are touched by the I/O thread only: no locks |
| **Cancel-on-disconnect** | resting orders of a dropped session are cancelled (common exchange safety feature) |

### Security checks in the gateway
* Must log in with a known account before sending orders.
* A session can only cancel or modify **its own** orders (`REJECT_NOT_YOUR_ORDER`).
* Malformed frames (wrong length for the type) close the connection: we cannot find frame boundaries any more.

## Tests (`GatewayTest`)
login required and checked; crossing orders from two sessions produce acks and fills on both sides at the maker's
price; one session cannot cancel another's order; engine rejects come back with the client's own id; a frame sent
one byte at a time is reassembled; disconnect cancels resting orders; **a client that never reads is throttled by
TCP flow control while other sessions stay responsive** (in one run the flooder blocked after 243,699 orders, the
gateway had consumed 132,086, the rest sat in kernel socket buffers).

## Measured (same 4 vCPU container, load generator and server on the same machine over loopback)
Round trip = scheduled send time -> ACCEPTED received (coordinated-omission corrected), server wait = YIELDING.

| Connections | Offered (orders + cancels) | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|
| 1 | 10,000 msg/s | 40.0 us | 47.6 us | 2.7 ms | 6.5 ms |
| 1 | 50,000 msg/s | 40.8 us | 91.8 us | 0.95 ms | 5.4 ms |
| 2 | 100,000 msg/s | 1.26 ms | 3.98 ms | 6.5 ms | 17.1 ms |

The last row is CPU saturation, not a protocol limit: 3 server threads + 4 load-generator threads on 4 shared
vCPUs. Run the load generator on a different machine (or pin threads to separate cores) for real numbers. The
median of ~40 us includes two loopback TCP hops, two thread hand-offs each way and the Java client.

## Try it
```
CP=$(mvn -q -pl exchange-gateway dependency:build-classpath -Dmdep.outputFile=/dev/stdout):exchange-gateway/target/classes
java -cp $CP com.exchange.gateway.GatewayMain --port=9001 &
java -cp $CP com.exchange.gateway.LoadGenerator --port=9001 --connections=1 --rate=50000 --seconds=10
```

## Interview questions this phase prepares you for
* *How does one thread serve thousands of connections? select vs poll vs epoll?* (epoll: O(ready) not O(watched), edge vs level triggered; Java's Selector is level-triggered)
* *TCP is a stream: how do you know where a message ends?*
* *What happens when a client sends faster than you can process?* (flow control, receive window, no unbounded buffers)
* *What happens when a client stops reading?* (slow consumer handling)
* *What is Nagle's algorithm and why disable it? What about delayed ACKs?*
* *Why binary instead of JSON/FIX text?* (fixed offsets, no allocation, no delimiter scanning; FIX/SBE exist for this)
* *Explain the lost wake-up problem.* (and why a release store is not enough: StoreLoad reordering)
* *Thread-per-connection vs event loop: trade-offs?* (simplicity and blocking APIs vs memory/context switches; Java 21 virtual threads change this)
