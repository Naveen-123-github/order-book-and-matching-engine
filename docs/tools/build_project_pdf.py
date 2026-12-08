# Builds docs/Exchange-Project-Document.pdf.  Needs: pip install reportlab, and DejaVu fonts (fonts-dejavu-core).
#   python3 docs/tools/build_project_pdf.py docs/Exchange-Project-Document.pdf
import sys
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.enums import TA_CENTER
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (BaseDocTemplate, PageTemplate, Frame, Paragraph, Spacer, Table, TableStyle,
                                PageBreak, KeepTogether, Preformatted)
from reportlab.graphics.shapes import Drawing, Rect, String, Line, Polygon
from reportlab.platypus.tableofcontents import TableOfContents

F = "/usr/share/fonts/truetype/dejavu/"
pdfmetrics.registerFont(TTFont("Sans", F + "DejaVuSans.ttf"))
pdfmetrics.registerFont(TTFont("Sans-Bold", F + "DejaVuSans-Bold.ttf"))
pdfmetrics.registerFont(TTFont("Mono", F + "DejaVuSansMono.ttf"))
pdfmetrics.registerFontFamily("Sans", normal="Sans", bold="Sans-Bold", italic="Sans", boldItalic="Sans-Bold")

INK = colors.HexColor("#1f2430"); MUTED = colors.HexColor("#5b6272"); ACCENT = colors.HexColor("#1d5fa8")
LIGHT = colors.HexColor("#eef3f9"); RULE = colors.HexColor("#c9d3e0")

body = ParagraphStyle("body", fontName="Sans", fontSize=9.6, leading=14, textColor=INK, spaceAfter=5)
small = ParagraphStyle("small", parent=body, fontSize=8.4, leading=11.5, spaceAfter=0)
cell = ParagraphStyle("cell", parent=body, fontSize=8.4, leading=11.2, spaceAfter=0)
cellb = ParagraphStyle("cellb", parent=cell, fontName="Sans-Bold", textColor=colors.white)
h1 = ParagraphStyle("h1", fontName="Sans-Bold", fontSize=15, leading=19, textColor=ACCENT, spaceBefore=6, spaceAfter=8)
h2 = ParagraphStyle("h2", fontName="Sans-Bold", fontSize=11, leading=14, textColor=INK, spaceBefore=8, spaceAfter=4)
bullet = ParagraphStyle("bullet", parent=body, leftIndent=12, bulletIndent=2, spaceAfter=2)
code = ParagraphStyle("code", fontName="Mono", fontSize=7.8, leading=10.2, textColor=INK, backColor=LIGHT,
                      borderPadding=5, leftIndent=4, rightIndent=4, spaceBefore=3, spaceAfter=8)
note = ParagraphStyle("note", parent=body, backColor=LIGHT, borderPadding=6, leftIndent=4, rightIndent=4,
                      spaceBefore=4, spaceAfter=10, fontSize=9)

story = []
def P(t, s=body): story.append(Paragraph(t, s))
def H1(t):
    p = Paragraph(t, h1); p.toc = t; story.append(p)
def H2(t): story.append(Paragraph(t, h2))
def B(items):
    for i in items: story.append(Paragraph(i, bullet, bulletText="•"))
    story.append(Spacer(1, 4))
def C(t): story.append(Preformatted(t, code))
def T(rows, widths, head=True):
    data = [[Paragraph(str(c), cellb if (head and r == 0) else cell) for c in row] for r, row in enumerate(rows)]
    t = Table(data, colWidths=[w * mm for w in widths], repeatRows=1 if head else 0)
    st = [("GRID", (0, 0), (-1, -1), 0.4, RULE), ("VALIGN", (0, 0), (-1, -1), "TOP"),
          ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
          ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f6f8fb")])]
    if head: st.append(("BACKGROUND", (0, 0), (-1, 0), ACCENT))
    t.setStyle(TableStyle(st)); story.append(t); story.append(Spacer(1, 8))

class Doc(BaseDocTemplate):
    def afterFlowable(self, f):
        if hasattr(f, "toc"): self.notify("TOCEntry", (0, f.toc, self.page))

def page_deco(c, d):
    if d.page == 1: return
    c.saveState(); c.setFont("Sans", 7.5); c.setFillColor(MUTED)
    c.drawString(18 * mm, 10 * mm, "Exchange: low-latency matching engine with MySQL — project document")
    c.drawRightString(A4[0] - 18 * mm, 10 * mm, f"Page {d.page}")
    c.setStrokeColor(RULE); c.line(18 * mm, 13 * mm, A4[0] - 18 * mm, 13 * mm); c.restoreState()

# ------------------------------------------------------------------ cover
story.append(Spacer(1, 55 * mm))
story.append(Paragraph("Exchange", ParagraphStyle("t", fontName="Sans-Bold", fontSize=34, leading=40, textColor=ACCENT)))
story.append(Paragraph("A low-latency stock exchange matching engine with MySQL as the system of record",
                       ParagraphStyle("st", fontName="Sans", fontSize=15, leading=20, textColor=INK, spaceAfter=18)))
story.append(Paragraph("Project document: what it is, use cases, architecture, tech stack, concepts, "
                       "measured results, and how to run and deploy it.", ParagraphStyle("d", parent=body, fontSize=11, leading=16, textColor=MUTED)))
story.append(Spacer(1, 30 * mm))
T([["Language", "Java 21"], ["Repository", "github.com/Naveen-123-github/order-book-and-matching-engine"],
   ["Modules", "exchange-core, exchange-persistence, exchange-gateway, exchange-app, exchange-bench"],
   ["Built in", "7 phases, each with a design write-up in docs/"]], [35, 120], head=False)
story.append(PageBreak())

# ------------------------------------------------------------------ TOC
story.append(Paragraph("Contents", h1))
toc = TableOfContents()
toc.levelStyles = [ParagraphStyle("toc", fontName="Sans", fontSize=10, leading=17, textColor=INK)]
story.append(toc); story.append(PageBreak())

# ------------------------------------------------------------------ 1
H1("1. What this project is")
P("This project is the core of a <b>stock exchange</b>, built from first principles in Java. Traders send orders "
  "(\"buy 100 INFY at ₹1,500\"); the exchange keeps an <b>order book</b> of everyone's waiting orders for each stock, "
  "and its <b>matching engine</b> pairs buyers with sellers fairly and instantly: the best price goes first, and at "
  "the same price, whoever came first goes first (<b>price-time priority</b>). Every match is a <b>trade</b>, which "
  "must then be recorded permanently and <b>settled</b>: money moves from buyer to seller and shares from seller to buyer.")
P("Real exchanges (NSE, BSE, NASDAQ, crypto exchanges) do this millions of times per second, must never lose an "
  "order even if the machine crashes, and must keep the books perfectly balanced. This project implements that whole "
  "path end to end:")
B(["an in-memory matching engine that processes an order in tens to hundreds of <b>nanoseconds</b>;",
   "lock-free queues that move orders between threads without locks or garbage;",
   "a <b>write-ahead journal</b> on disk so that a crash (even <font face='Mono'>kill -9</font>) loses nothing;",
   "<b>MySQL</b> as the permanent record: orders, trades and a double-entry <b>ledger</b> of balances, with settlement and reconciliation;",
   "a binary <b>TCP gateway</b> for trading clients, plus a <b>REST/WebSocket API</b> and a live web dashboard;",
   "monitoring (Prometheus, Grafana), Docker packaging, automated tests in CI, and AWS deployment scripts."])
H2("The goal behind it")
P("The project was designed as a portfolio piece for systems-heavy roles (for example at trading firms such as "
  "D. E. Shaw). Each component deliberately applies <b>operating-system</b> concepts (threads, CPU caches, memory, "
  "file I/O, fsync, sockets, signals) and <b>database</b> concepts (transactions, isolation, locking, deadlocks, "
  "indexing, partitioning, write-ahead logging). Every performance claim is backed by a measurement, and each of "
  "the 7 phases has a write-up explaining the design, the alternatives and likely interview questions.")
P("<b>Note on numbers:</b> all figures in this document were measured on a 4-vCPU cloud container (Intel Xeon "
  "2.3 GHz, JDK 21). They are indicative; rerun the benchmarks on your own hardware before quoting them.", note)

# ------------------------------------------------------------------ 2
H1("2. Use cases")
T([["Use case", "How this project serves it"],
   ["Stock / crypto exchange core", "Matching engine, order types (LIMIT, MARKET, IOC, FOK), cancel/modify, price bands, trade reporting, settlement and a ledger: the heart of any trading venue."],
   ["Broker internal crossing", "A broker can match its own clients' buy and sell orders internally before routing to the exchange, using the same engine."],
   ["Market simulation and backtesting", "The deterministic engine + order-flow generator replays the same input to the same output, so strategies can be tested against a realistic order book."],
   ["Load and latency testing", "The load generator and latency harnesses measure throughput and p50/p99/p99.9 latency of a trading pipeline under controlled load."],
   ["Teaching OS and DBMS", "Each concept (lock-free queues, mmap, fsync, isolation levels, deadlocks, indexes) has a runnable demo or benchmark with explanations."],
   ["Interview preparation / portfolio", "A single project that demonstrates low-latency Java, concurrency, durability, SQL depth, networking, observability, Docker, CI and cloud."],
   ["Reference for event-sourced systems", "Shows the journal + snapshot + replay pattern, idempotent consumers and consumer-aware log retention used by Kafka-style systems."]],
  [48, 126])
H2("Who uses the running system")
B(["<b>Traders / trading programs</b> connect over TCP (fast binary protocol) or REST to place, modify and cancel orders.",
   "<b>Market watchers</b> open the dashboard or the WebSocket feed for live order books and trades.",
   "<b>Back office</b> queries MySQL: trades, account statements, balances, reconciliation reports.",
   "<b>Operators</b> watch Grafana dashboards: throughput, latency, queue depths, MySQL lag, GC pauses."])

# ------------------------------------------------------------------ 3
H1("3. Features")
T([["Area", "Features"],
   ["Trading", "LIMIT, MARKET, IOC (immediate-or-cancel), FOK (fill-or-kill) orders; cancel; modify (reducing quantity keeps queue priority, otherwise cancel/replace); price bands; integer tick prices (paise); multiple symbols"],
   ["Engine", "Single-threaded, deterministic; two order-book implementations (TreeMap and array of price levels); intrusive FIFO lists; object pooling; primitive hash map for order lookup"],
   ["Concurrency", "Lock-free MPSC input ring and SPSC output ring; padded sequences against false sharing; busy-spin / yielding / parking wait strategies; backpressure"],
   ["Durability", "Write-ahead journal (FileChannel or memory-mapped) with CRC32C checksums and group commit; snapshots; crash recovery = snapshot + replay + torn-tail truncation; journal compaction"],
   ["Database", "MySQL schema in 3NF with Flyway migrations; write-behind batching; idempotent writes; double-entry ledger; settlement workers (SKIP LOCKED); reconciliation checks; dead-letter table"],
   ["Networking", "NIO TCP gateway with a binary protocol, login, per-session ownership checks, cancel-on-disconnect, slow-consumer handling; REST API; WebSocket market data"],
   ["Operations", "Prometheus metrics, Grafana dashboard, live HTML dashboard, Docker image, docker-compose stack, GitHub Actions CI, Terraform for AWS, OS tuning script"]],
  [30, 144])

# ------------------------------------------------------------------ 4 architecture
H1("4. Architecture")
d = Drawing(174 * mm, 92 * mm)
def box(x, y, w, h, label, sub="", fill=LIGHT, stroke=ACCENT):
    d.add(Rect(x * mm, y * mm, w * mm, h * mm, fillColor=fill, strokeColor=stroke, strokeWidth=0.8, rx=4, ry=4))
    d.add(String((x + w / 2) * mm, (y + h / 2 + (1.5 if sub else -1)) * mm, label, fontName="Sans-Bold", fontSize=8, textAnchor="middle", fillColor=INK))
    if sub: d.add(String((x + w / 2) * mm, (y + h / 2 - 3.2) * mm, sub, fontName="Sans", fontSize=6.5, textAnchor="middle", fillColor=MUTED))
def arrow(x1, y1, x2, y2):
    d.add(Line(x1 * mm, y1 * mm, x2 * mm, y2 * mm, strokeColor=MUTED, strokeWidth=0.9))
    import math
    a = math.atan2(y2 - y1, x2 - x1); L = 2.2
    p1 = (x2 - L * math.cos(a - 0.45), y2 - L * math.sin(a - 0.45)); p2 = (x2 - L * math.cos(a + 0.45), y2 - L * math.sin(a + 0.45))
    d.add(Polygon([x2 * mm, y2 * mm, p1[0] * mm, p1[1] * mm, p2[0] * mm, p2[1] * mm], fillColor=MUTED, strokeColor=MUTED))
box(0, 70, 34, 14, "TCP clients", "binary protocol")
box(0, 48, 34, 14, "Browsers / REST", "HTTP + WebSocket")
box(42, 70, 30, 14, "Gateway", "NIO selector")
box(42, 48, 30, 14, "HTTP API", "Javalin / Jetty")
box(80, 56, 22, 20, "MPSC ring", "lock-free")
box(108, 52, 28, 28, "ENGINE", "single thread", fill=colors.HexColor("#dce8f6"))
box(108, 22, 28, 18, "Journal", "WAL + fsync")
box(108, 0, 28, 14, "Snapshots", "background")
box(142, 56, 32, 20, "Dispatcher", "SPSC ring")
box(142, 30, 32, 16, "MySQL", "write-behind")
box(142, 6, 32, 16, "Settlement", "+ reconciliation")
arrow(34, 77, 42, 77); arrow(34, 55, 42, 55); arrow(72, 77, 80, 70); arrow(72, 55, 80, 62)
arrow(102, 66, 108, 66); arrow(122, 52, 122, 40); arrow(122, 22, 122, 14); arrow(136, 66, 142, 66)
arrow(158, 56, 158, 46); arrow(158, 30, 158, 22)
story.append(d)
P("The dispatcher fans every engine event out to the gateway (client replies), the market-data view (dashboard, WebSocket), metrics and the MySQL write-behind queue.", small)
story.append(Spacer(1, 6))
H2("How an order flows through the system")
B(["<b>1. Ingress.</b> A client sends an order over TCP (gateway thread, non-blocking NIO) or REST (Jetty thread). The order is validated and placed on the lock-free <b>MPSC input ring</b>. If the ring is full the gateway stops reading the socket, so TCP flow control pushes back on the client (backpressure).",
   "<b>2. Sequence and journal.</b> The single <b>engine thread</b> takes a batch of commands, gives each a sequence number and appends it to the <b>journal</b>. One <font face='Mono'>fsync</font> covers the whole batch (<b>group commit</b>).",
   "<b>3. Match.</b> The engine matches against the order book in memory: trades at the resting order's price, best price first, earliest first.",
   "<b>4. Publish after commit.</b> Output events (accepted, trade, canceled...) go to the <b>SPSC output ring</b> only after the journal batch is durable, so nobody is ever told about something that could be lost.",
   "<b>5. Dispatch.</b> The dispatcher thread fans events out: replies to the client's TCP session, the market-data view (dashboard/WebSocket), metrics, and the MySQL <b>write-behind</b> queue.",
   "<b>6. System of record.</b> A database writer stores orders and trades in batches, idempotently. Settlement workers then move cash and shares in a double-entry ledger, and reconciliation checks that everything balances."])
H2("Key design principle: single writer")
P("Only the engine thread ever touches the order books, so the engine needs no locks at all. Everything else "
  "communicates with it through queues and learns about its state from <b>events</b> or immutable snapshots. "
  "This is the same idea as the LMAX Disruptor architecture used in real trading systems.")
H2("Crash safety")
P("The journal is the source of truth. On startup the engine loads the newest usable snapshot and replays the "
  "journal after it, truncating a half-written (torn) last record. Events that MySQL had not yet stored are "
  "regenerated by the replay and re-sent; all database writes are idempotent, so duplicates are harmless. MySQL is "
  "treated like a Kafka consumer with an offset: snapshots and journal segments are only deleted once MySQL has "
  "passed them.")

# ------------------------------------------------------------------ 5 tech stack
H1("5. Tech stack")
T([["Layer", "Technology", "Why it was chosen"],
   ["Language / runtime", "Java 21 (OpenJDK), ZGC", "Strong concurrency primitives (VarHandle, memory model), mature JIT, and low-pause GC (ZGC max pause 3.9 ms measured)"],
   ["Build", "Maven (multi-module), Maven Shade", "Standard Java build; fat jars for the app and benchmarks"],
   ["Core engine", "Plain Java, no dependencies", "Full control over allocation and threading; nothing on the hot path that we did not write"],
   ["Concurrency", "Hand-written SPSC/MPSC ring buffers, VarHandle", "Lock-free, garbage-free hand-off between threads; measured faster than ArrayBlockingQueue"],
   ["Durability", "FileChannel, MappedByteBuffer (mmap), CRC32C", "Write-ahead log with checksums, both I/O styles compared; Kafka deliberately replaced by an own WAL to learn the internals"],
   ["Database", "MySQL 8 (InnoDB)", "ACID transactions, row locking, MVCC isolation levels, the system of record for money"],
   ["DB access", "JDBC, HikariCP, Flyway", "Plain SQL for full control (no ORM); a fast connection pool; versioned schema migrations"],
   ["Networking", "Java NIO (Selector / epoll)", "One thread serves many TCP connections; custom binary protocol"],
   ["Web API", "Javalin 6 (Jetty), Jackson", "Lightweight REST + WebSocket server; JSON"],
   ["Frontend", "Single HTML page, vanilla JavaScript", "Live order books and trade tape over WebSocket, no build step"],
   ["Monitoring", "Prometheus simpleclient, Grafana", "Metrics endpoint and a provisioned dashboard"],
   ["Testing", "JUnit 5, differential testing, crash scripts", "Correctness vs a reference engine; kill -9 recovery tests"],
   ["Benchmarking", "JMH, HdrHistogram", "Reliable micro-benchmarks; latency percentiles without coordinated omission"],
   ["Packaging / CI", "Docker, docker-compose, GitHub Actions", "One-command local stack; automated tests, crash tests and image builds"],
   ["Cloud", "Terraform, cloud-init, AWS EC2 + EBS", "Reproducible deployment on your own AWS account"]],
  [30, 50, 94])

# ------------------------------------------------------------------ 6 modules
H1("6. Code structure")
T([["Module", "Contents"],
   ["exchange-core", "Domain (orders, commands), order books (TreeMap and array), matching engine, ring buffers and wait strategies, journal (FileChannel / mmap), snapshots, recovery, order-flow simulator. No external dependencies."],
   ["exchange-persistence", "MySQL schema (Flyway), write-behind persister, ledger service, settlement service, reconciliation, query service, and DB demos (isolation, deadlocks, indexing)."],
   ["exchange-gateway", "Binary protocol, NIO TCP gateway server, client, standalone gateway main, load generator."],
   ["exchange-app", "The deployable service: startup/recovery wiring, REST + WebSocket API, market-data view, metrics, dashboard."],
   ["exchange-bench", "JMH benchmarks and latency harnesses: book latency, pipeline latency, fsync, crash-recovery check, DB load and EXPLAIN."],
   ["docs/, scripts/, deploy/", "Phase write-ups, benchmark and crash-test scripts, Docker/Prometheus/Grafana config, Terraform and OS tuning."]],
  [38, 136])
H2("The seven phases")
T([["Phase", "Delivered"],
   ["1. Matching engine", "Price-time priority, order types, two book implementations, differential test vs a reference engine"],
   ["2. Concurrency & performance", "Ring buffers, threading model, wait strategies, JMH benchmarks, GC comparison"],
   ["3. Journal, snapshots, recovery", "WAL with group commit, fsync study, snapshots, recovery, kill -9 crash tests"],
   ["4. MySQL", "Schema, ledger, settlement, isolation and deadlock demos, indexing and partitioning"],
   ["5. TCP gateway", "NIO server, binary protocol, backpressure, slow consumers, load generator"],
   ["6. Application", "Wiring, REST/WebSocket, dashboard, metrics, Docker, CI, whole-app crash test"],
   ["7. Cloud deployment", "Terraform for AWS, cloud-init, OS tuning"]], [50, 124])

# ------------------------------------------------------------------ 7 concepts
H1("7. Concepts applied")
H2("Operating systems")
T([["Concept", "Where and how"],
   ["Threads, single-writer principle", "Only the engine thread mutates order books; no locks on the hot path"],
   ["CPU caches, false sharing", "Sequence counters padded to separate cache lines"],
   ["Memory ordering, atomics", "VarHandle release/acquire and CAS in the MPSC ring buffer"],
   ["Scheduling, busy-wait vs blocking", "Busy-spin, yielding and parking wait strategies, measured against each other"],
   ["Lost wake-up problem", "Gateway wake-up flag with getAndSet + full fence (Dekker-style)"],
   ["Deadlock", "JVM lock-ordering deadlock demo and fix; database deadlocks avoided by sorted lock order"],
   ["Memory management, GC", "Object pools (68 to 2 bytes allocated per command); G1 vs ZGC vs Parallel pause times"],
   ["File I/O, page cache", "FileChannel vs mmap journals; fsync / msync; directory fsync after rename"],
   ["Crash consistency", "Checksummed records, torn-write detection, atomic rename for snapshots, write-ahead rule"],
   ["Non-blocking I/O", "Selector (epoll), partial reads/writes, framing, TCP flow control as backpressure, TCP_NODELAY"],
   ["Signals and process lifecycle", "SIGTERM runs graceful shutdown (final snapshot); SIGKILL relies on the journal; PID 1 in Docker"],
   ["OS tuning", "Swappiness, transparent huge pages, socket backlog, dirty-page writeback, CPU isolation"]], [52, 122])
H2("Database management (MySQL / InnoDB)")
T([["Concept", "Where and how"],
   ["Normalization (3NF), constraints", "Accounts, instruments, orders, trades, ledger tables with keys and foreign keys"],
   ["Schema migrations", "Flyway versioned migrations"],
   ["ACID transactions", "Settlement posts balanced double-entry ledger transactions atomically"],
   ["Isolation levels", "Lost update and double-spend demos at READ COMMITTED vs REPEATABLE READ"],
   ["Pessimistic vs optimistic locking", "SELECT ... FOR UPDATE vs version columns vs conditional updates"],
   ["Deadlocks", "Reproduced InnoDB deadlock (error 1213), retry with backoff, prevention by lock ordering"],
   ["Job queue pattern", "Settlement workers claim trades with FOR UPDATE SKIP LOCKED"],
   ["Idempotency", "INSERT IGNORE, sequence guards and idempotency keys make replays harmless"],
   ["Batching, set-based SQL", "Write-behind multi-row statements; set-based settlement 7.6x faster than row-by-row"],
   ["Indexing", "Composite and covering indexes verified with EXPLAIN (11x to 341x faster)"],
   ["Partitioning", "RANGE COLUMNS partitioning of a trade archive by day; partition pruning verified"],
   ["Write-ahead logging, checkpoints", "The engine's own journal and the persistence watermark mirror InnoDB's redo log and checkpoints"]], [52, 122])

# ------------------------------------------------------------------ 8 results
H1("8. Measured results")
T([["What", "Result"],
   ["Correctness", "600,000 random commands x 2 book types: identical event streams to the reference engine"],
   ["Order book (JMH)", "72.8 ns/op (array book) vs 97.3 ns/op (TreeMap book)"],
   ["Per-command latency", "p50 161-277 ns, p99 0.8-1.0 µs; 3.1-3.7 million commands/s on one core"],
   ["Allocation", "Object pool: 67.9 -> 2.0 bytes allocated per command, 0 GCs during the run"],
   ["Garbage collectors (max pause)", "ZGC 3.9 ms, G1 25.1 ms, Parallel 545.8 ms"],
   ["Queues (transfers per µs)", "SPSC 11.4, MPSC 9.2, ArrayBlockingQueue 6.9"],
   ["Pipeline at 200k commands/s", "Busy-spin p50 2.57 µs, p99 45.6 µs; parking p99 238 µs; yielding p99 530 µs"],
   ["fsync and group commit", "fsync p50 about 161 µs; 20-46 commands per fsync under load; one fsync per command caps at 5,680 commands/s"],
   ["Engine crash recovery", "Repeated kill -9 with FileChannel and mmap journals (including a real torn tail): exact state every time; 9.6 million commands"],
   ["Whole-app crash test", "3 x kill -9 at 40k msgs/s with MySQL far behind: 479,389 trades, no gaps, all settled, reconciliation clean, engine and MySQL agree on 153,606 resting orders"],
   ["MySQL throughput", "Write-behind about 29,000 events/s; settlement 5,275 trades/s (set-based)"],
   ["TCP gateway", "50k msgs/s on one connection: round trip p50 40.8 µs, p99 0.95 ms"]], [48, 126])

# ------------------------------------------------------------------ 9 testing
H1("9. Testing and reliability")
B(["<b>Unit tests</b> for order books, hash map, ring buffers, journal, snapshots and recovery (parameterised over both book types).",
   "<b>Differential testing</b>: random commands are fed to the fast engine and to a deliberately simple reference engine; their outputs must be identical.",
   "<b>MySQL integration tests</b> (Maven profile <font face='Mono'>mysql-tests</font>): isolation, deadlock and indexing demos, end-to-end persistence, settlement and reconciliation, replay idempotency.",
   "<b>Crash tests</b>: <font face='Mono'>scripts/crash-test.sh</font> kills the engine at random moments; <font face='Mono'>scripts/app-crash-test.sh</font> kills the whole application under load and checks MySQL against the engine.",
   "<b>CI</b> (GitHub Actions) runs all of the above, a benchmark smoke run, the Docker build with a compose smoke test, and Terraform validation."])
H2("Bugs found by crash testing (and fixed)")
T([["Bug", "Cause", "Fix / lesson"],
   ["Trades lost after a crash", "A database batch could end between the trades of one order, but the checkpoint claimed the whole order was saved", "Checkpoint records the last command that is certainly complete; a checkpoint must sit on a transaction boundary"],
   ["Settlement SQL error", "A batch of self-trades netted to nothing, producing an empty INSERT", "Skip empty batches; always test the empty case of set-based SQL"],
   ["~86k trades never reached MySQL", "A snapshot was taken ahead of MySQL and the journal behind it was deleted, so those events could not be regenerated", "Treat MySQL as a journal consumer: retention follows the slowest consumer (like Kafka consumer offsets)"]],
  [34, 70, 70])

# ------------------------------------------------------------------ 10 API
H1("10. Interfaces")
H2("REST and WebSocket API")
T([["Endpoint", "Purpose"],
   ["POST /api/orders", "Place an order; the response contains its events (accepted / rejected, fills, cancel of an IOC remainder)"],
   ["DELETE /api/orders/{id}?symbol=", "Cancel an order"],
   ["PUT /api/orders/{id}", "Modify price/quantity"],
   ["GET /api/book/{symbol}, /api/market", "Live L2 order book(s) and recent trades"],
   ["GET /api/orders/{id}, /api/orders/{id}/trades", "Order status and its trades (from MySQL)"],
   ["GET /api/accounts/{id}/orders | balances | statement", "Open orders, balances, ledger statement"],
   ["GET /api/trades/{symbol}", "Recent trades (from MySQL)"],
   ["GET /api/stats, /api/health, /api/reconciliation", "System statistics, health check, ledger consistency checks"],
   ["GET /metrics", "Prometheus metrics"],
   ["WS /ws/market", "Live market data, conflated every 200 ms"]], [70, 104])
C('POST /api/orders\n{"accountId":1,"symbol":"INFY","side":"BUY","type":"LIMIT","price":150000,"quantity":10}\n'
  '-> {"orderId":2,"sequence":2,"events":[{"type":"ACCEPTED",...},{"type":"TRADE","price":150000,"quantity":10,...}]}')
P("Prices are integers in paise (150000 = ₹1,500.00) to avoid floating-point rounding errors with money. The demo has no authentication; the account id is taken from the request.", small)
H2("TCP binary protocol")
P("Frames are a 2-byte length plus a 1-byte type. Client messages: LOGIN, NEW_ORDER, CANCEL, MODIFY. Server "
  "messages: LOGIN_ACK, ACCEPTED, REJECTED, FILL, CANCELED, MODIFIED. A session can only cancel or modify its own "
  "orders, and its open orders are canceled automatically if it disconnects.")

# ------------------------------------------------------------------ 11 run
H1("11. How to run")
H2("With Docker (recommended)")
C("git clone https://github.com/Naveen-123-github/order-book-and-matching-engine.git\ncd order-book-and-matching-engine\n"
  "docker compose up -d --build            # MySQL + exchange + Prometheus + Grafana\n"
  "# dashboard  http://localhost:8080     Grafana  http://localhost:3000     Prometheus  http://localhost:9090\n"
  "docker compose --profile load run --rm loadgen     # generate trading load")
H2("Without Docker")
C("# needs JDK 21, Maven, and MySQL with user exchange/exchange owning database 'exchange'\n"
  "mvn -q -pl exchange-app -am package -DskipTests\njava -jar exchange-app/target/exchange.jar\n"
  "EXCHANGE_DB_ENABLED=false java -jar exchange-app/target/exchange.jar   # engine only, no MySQL")
H2("Tests, benchmarks and experiments")
C("mvn verify                         # unit + differential tests\nmvn verify -Pmysql-tests           # + MySQL demos and end-to-end tests\n"
  "scripts/crash-test.sh 5 channel    # kill -9 the engine, verify exact recovery\n"
  "scripts/app-crash-test.sh 3        # kill -9 the whole app under load, verify MySQL\n"
  "scripts/bench.sh                   # all benchmarks -> bench-results/")
H2("Configuration (environment variables)")
T([["Variable", "Default", "Meaning"],
   ["EXCHANGE_DB_URL / _USER / _PASSWORD", "localhost / exchange", "MySQL connection"],
   ["EXCHANGE_DB_ENABLED", "true", "Run with or without MySQL"],
   ["EXCHANGE_HTTP_PORT, EXCHANGE_GATEWAY_PORT", "8080, 9001", "REST/dashboard and TCP gateway ports"],
   ["EXCHANGE_DATA_DIR", "data/exchange", "Journal and snapshot directory"],
   ["EXCHANGE_JOURNAL, EXCHANGE_SYNC", "channel, BATCH", "Journal type (channel / mmap) and fsync policy (NONE / BATCH / EVERY_COMMAND)"],
   ["EXCHANGE_WAIT", "YIELDING", "Engine wait strategy (BUSY_SPIN / YIELDING / PARKING)"],
   ["EXCHANGE_SNAPSHOT_EVERY", "1000000", "Commands between snapshots"],
   ["EXCHANGE_DEMO_ACCOUNTS, EXCHANGE_SETTLEMENT_WORKERS", "100, 1", "Seeded demo accounts; settlement threads"]], [62, 38, 74])

# ------------------------------------------------------------------ 12 deploy
H1("12. Cloud deployment (AWS)")
P("<font face='Mono'>deploy/aws/</font> contains Terraform that creates one compute-optimised EC2 instance "
  "(c6i.xlarge, Ubuntu 24.04) reachable only from your IP address, with a separate gp3 EBS volume for the journal, "
  "snapshots and MySQL data. On first boot, cloud-init installs Docker, mounts the volume, applies OS tuning and "
  "starts the docker-compose stack.")
C("aws configure                          # your AWS credentials\nscripts/deploy-aws.sh my-key-pair      # prints dashboard, Grafana, gateway and SSH addresses\n"
  "scripts/deploy-aws.sh destroy          # tear everything down")
P("Approximate cost while running: USD 4-5 per day for the instance plus storage. Destroy the stack when you are done. "
  "These scripts are validated in CI but have not been applied to a real AWS account as part of this project.", small)
H2("Why one machine, and how it would scale")
P("The engine is a single writer by design, so it scales <b>up</b> (a faster core), not out. To handle more symbols, "
  "run one engine per group of symbols (sharding by symbol), each with its own journal. For high availability, a "
  "real exchange replicates the journal to a hot standby before acknowledging orders.")

# ------------------------------------------------------------------ 13 limits
H1("13. Limitations and future work")
B(["<b>No authentication or authorization</b> on the REST API (demo only); a real system needs user accounts, API keys and TLS.",
   "<b>No pre-trade risk checks</b> (margin, position limits, balance checks before accepting an order).",
   "<b>Single node:</b> no journal replication or automatic failover yet.",
   "<b>More order types</b> could be added: stop orders, iceberg orders, good-till-date, self-trade prevention.",
   "<b>Market data</b> is L2 (aggregated by price) over WebSocket; a binary multicast feed (like real exchanges) would be faster.",
   "<b>Cloud numbers</b> are not yet measured: run the benchmarks on the AWS instance and compare fsync latency on EBS with local disk."])

H1("14. Glossary")
T([["Term", "Meaning"],
   ["Order book", "All waiting buy orders (bids) and sell orders (asks) for one stock, sorted by price"],
   ["Price-time priority", "Best price matches first; at equal price, the earlier order matches first"],
   ["LIMIT / MARKET", "Trade at this price or better / trade now at any price"],
   ["IOC / FOK", "Fill what you can immediately and cancel the rest / fill completely or not at all"],
   ["Matching engine", "The component that pairs buy and sell orders into trades"],
   ["Settlement", "Moving money and shares between accounts after a trade"],
   ["Double-entry ledger", "Every movement is recorded twice (debit and credit) so every transaction sums to zero"],
   ["Write-ahead log (journal)", "Every command is written to disk before its effects are published"],
   ["fsync / group commit", "Forcing data to the physical disk / one fsync covering many commands"],
   ["Snapshot", "A saved copy of the whole engine state, so recovery need not replay from the beginning"],
   ["Idempotent", "Applying the same operation twice has the same effect as once"],
   ["Backpressure", "Slowing down producers when consumers cannot keep up, instead of buffering forever"],
   ["p50 / p99", "Median latency / the latency 99% of operations are faster than"],
   ["Lock-free ring buffer", "A fixed-size circular queue that threads share using atomic operations instead of locks"]], [44, 130])

doc = Doc(sys.argv[1], pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm, bottomMargin=18 * mm,
          title="Exchange: project document", subject="Low-latency matching engine with MySQL")
frame = Frame(doc.leftMargin, doc.bottomMargin, doc.width, doc.height, id="f")
doc.addPageTemplates([PageTemplate(id="p", frames=[frame], onPage=page_deco)])
doc.multiBuild(story)
