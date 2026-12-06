# Phase 1: The matching engine

## What was built

`exchange-core` holds a price-time-priority limit order book and a multi-symbol matching engine.

| Piece | File | Purpose |
|---|---|---|
| `Command` | `domain/Command.java` | One input (new / cancel / modify). Mutable so ring-buffer slots can reuse it. |
| `Order` | `domain/Order.java` | A resting order. Also the node of an intrusive linked list. |
| `PriceLevel` | `book/PriceLevel.java` | FIFO queue of orders at one price, with running total quantity. |
| `PriceLevels` | `book/PriceLevels.java` | One side of the book. Two implementations: `TreeMapPriceLevels`, `ArrayPriceLevels`. |
| `OrderBook` | `book/OrderBook.java` | Matching logic for one symbol. |
| `MatchingEngine` | `engine/MatchingEngine.java` | Routes commands to books, owns the trade-id counter. |
| `LongObjectHashMap` | `util/LongObjectHashMap.java` | orderId -> Order index without boxing. |
| `OrderPool` | `util/OrderPool.java` | Recycles `Order` objects so steady-state matching allocates nothing. |

### Rules implemented
* **Price priority**: best price first (highest bid, lowest ask).
* **Time priority**: at the same price, first come first served (`priorityTime` = engine sequence).
* **Trade price** = the resting (maker) order's price.
* **Order types**: LIMIT (rests), MARKET (never rests), IOC (limit price, never rests), FOK (all or nothing).
* **Cancel**: O(1) via the id index and the intrusive list.
* **Modify**: reducing size at the same price keeps queue position; anything else is cancel/replace and goes to the
  back of the queue (this is how NSE/most exchanges behave: you cannot jump the queue by editing an order).
* **Validation**: bad id, zero quantity, non-positive price, price outside the band, duplicate live id, unknown symbol.

## Key design decisions and the alternatives

| Decision | Alternative | Why |
|---|---|---|
| Prices as `long` ticks | `double`, `BigDecimal` | `double` cannot represent 0.1 exactly; `BigDecimal` allocates. Integers are exact and fast. |
| `TreeMap<Long, PriceLevel>` per side | `PriorityQueue` (heap) | A heap peeks the best in O(1) but cancelling deep in the book is O(n), and walking levels in order needs pops. A tree does all of it in O(log L). |
| Array of levels inside a price band | Tree | O(1) access and no allocation, but needs a bounded price range (exchanges have price bands anyway) and may scan to find the next level. Both are kept so Phase 2 can measure the difference. |
| Intrusive doubly linked list in each level | `ArrayDeque<Order>` | Removing from the middle of an ArrayDeque is O(n). With prev/next pointers inside `Order`, a cancel is O(1). |
| Primitive `long -> Order` open-addressing map | `HashMap<Long, Order>` | No boxing, no node objects, linear memory probing. Backward-shift deletion instead of tombstones. |
| Object pool | `new Order()` each time | No garbage means no GC pauses on the hot path. Same idea as a kernel slab allocator. |
| Single-threaded engine | Locks per book | One writer per book means no locks, no contention, deterministic output. Scale out by sharding symbols across threads. |
| Deterministic engine (no clock, no randomness) | Timestamps from `System.nanoTime()` | Lets us replay the journal after a crash and get *exactly* the same state (Phase 3). |

## How correctness is tested

1. `OrderBookTest`: hand-written scenarios (the Asha/Ravi/Meera partial fill, FIFO, sweeping several levels,
   market/IOC/FOK, cancel, modify priority rules, every reject reason, pool reuse). Each runs on both book types.
2. `DifferentialTest`: a deliberately naive `ReferenceEngine` (plain lists, linear scans) and the fast engine
   receive the same seeded random stream. After every command the event lists must be identical, and every
   5,000 commands the full books must be identical. Default run: 3 seeds x 200,000 commands x 2 book types.
   Longer soak: `mvn -pl exchange-core test -Dtest=DifferentialTest -Ddiff.commands=5000000 -Ddiff.seeds=20`.
3. `LongObjectHashMapTest`: 1M random put/get/remove operations against `java.util.HashMap`.

## Interview questions this phase prepares you for

* *Why a TreeMap and not a heap for price levels?* (see table above; know the complexities)
* *How is cancel O(1)?* Hash lookup to the `Order`, then unlink from the intrusive list.
* *What happens when the best level empties?* Tree: remove the key, O(log L). Array: scan towards worse prices.
* *Why not double for prices?*
* *How do you know the matching is correct?* Differential testing against a reference model, seeded and reproducible.
* *Why is the engine single-threaded? Isn't that slow?* Mechanical sympathy: no locks, no cache-line ping-pong;
  one core can do millions of operations per second. Shard by symbol for more.
* *What is the time complexity of a market order that sweeps k levels and f fills?* O(f + k log L).
* *Self-trade prevention?* Not implemented; real exchanges cancel one side when the same account would trade
  with itself. Good "what I'd add next" answer.

## Things to try yourself
* Break `PriceLevel.remove` (e.g. forget to fix `tail`) and watch `DifferentialTest` catch it.
* Change the modify rule so an increase keeps priority, and see which tests fail.
