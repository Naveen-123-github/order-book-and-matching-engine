# Phase 3: Write-ahead journal, snapshots and crash recovery

The engine keeps everything in memory. This phase makes sure a crash (`kill -9`, OOM, power cut) loses nothing
that was acknowledged.

## The idea in one paragraph
The engine is a **deterministic state machine** (Phase 1): same inputs in the same order -> same state. So we
only need to durably log the *inputs* in sequence order before acting on them (**write-ahead logging**). After
a crash: load the latest **snapshot** (state at sequence S), then **replay** the journal from S+1. This is the
same design as a database's redo log, Kafka's log, and Raft's replicated log.

## Components

| File | What it does | OS/DB concept |
|---|---|---|
| `journal/JournalCodec` | 55-byte records: length, CRC32C, payload | Checksums detect **torn writes** |
| `journal/FileChannelJournal` | Buffers a batch in a direct ByteBuffer, one `write()` + one `fdatasync` per batch | **System calls**, **page cache**, `fsync` vs `fdatasync` |
| `journal/MappedJournal` | Appends into an `mmap`ed, preallocated segment; `msync` on commit | **Memory-mapped files**, page faults, virtual memory |
| `journal/SyncPolicy` | NONE / BATCH / EVERY_COMMAND | Durability vs latency; **group commit** |
| `journal/JournalReader` | Replays segments, enforces contiguous sequences, distinguishes torn tail from corruption | Recovery, idempotent replay |
| `journal/JournalFiles` | Segment naming, directory fsync, compaction | **Directory entries need fsync too** |
| `snapshot/SnapshotStore` | Serialize engine; write tmp -> fsync -> atomic rename -> fsync dir; CRC; keep last 2 | **Atomic rename** (`rename(2)`), crash-safe file replacement |
| `snapshot/SnapshotWriter` | Serialize on the engine thread, write on a background thread, then delete covered segments | Keep slow I/O off the critical thread; **log compaction** |
| `recovery/Recovery` | Snapshot + replay + truncate torn tail | Same shape as ARIES redo |

### Ordering guarantee
`EngineProcessor`: sequence -> journal append -> match -> (end of batch) commit -> **then** publish outputs.
No client sees an ack, and the database sees no trade, for a command that is not durable. If we crash after
the commit but before the outputs reach MySQL, recovery replays those commands and the database writes are
idempotent (Phase 4, unique keys), so nothing is lost or doubled.

### Why fsync the directory?
Creating `journal-...log` or renaming `snapshot.tmp -> snapshot.bin` modifies the *directory*. `fsync(file)`
makes the file's data durable, not its name. Without `fsync(dir)` a power cut can leave a perfectly synced file
that no directory points to.

### Torn tail vs corruption
* Bad record at the very end of the last segment: the process died mid-write. Expected after a crash. Cut it off
  (`truncateTornTail`) and continue. That command was never acknowledged, so no one was told it happened.
* Bad record anywhere else, or a sequence gap: real corruption or a missing file. Refuse to start; a human must look.

## Results (same 4 vCPU container as Phase 2, ext4 on a virtual disk; rerun `scripts/bench.sh` yourself)

### Raw cost of one 55-byte record (`FsyncHarness`)
| | p50 | p99 | p99.9 |
|---|---|---|---|
| `write()` only (page cache) | 0.77 us | 5.6 us | 34.8 us |
| `write()` + `fdatasync` | 160.9 us | 323.6 us | 1,399.8 us |
| `write()` + `fsync` | 166.8 us | 260.7 us | 2,064.4 us |

A durable write is ~200x slower than a page-cache write. With one fsync per command the ceiling is ~6k
commands/s on this disk, whatever the code does.

### End-to-end pipeline with the journal (`PipelineLatencyHarness`, busy-spin)
| Journal | Offered | Achieved | p50 | p99 | p99.9 | Commands per fsync |
|---|---|---|---|---|---|---|
| FileChannel, no sync | 100k/s | 100k/s | 2.3 us | 139 us | 1.9 ms | (no fsync) |
| FileChannel, group commit | 100k/s | 100k/s | 315 us | 10.3 ms | 58.9 ms | 20.1 |
| mmap, group commit | 100k/s | 100k/s | 349 us | 1.5 ms | 3.4 ms | 24.6 |
| FileChannel, fsync every command | 20k/s | **5.7k/s** | 3.8 s | 7.6 s | 7.6 s | 1 |

Group commit is what makes durability affordable: while one fsync runs, the next ~20 commands queue up and
share the next fsync. Latency rises to roughly one fsync, but throughput stays at the offered rate. With
fsync-per-command the engine cannot keep up, the input queue fills, and latency grows without bound.

### Real crash tests (`scripts/crash-test.sh`)
`CrashRecoveryCheck run` feeds a deterministic stream into the threaded engine with a real journal and a
snapshot every 250k commands; the script `kill -9`s it at a random moment, then `verify` recovers and compares
against a clean single-threaded run of the same N commands.

| Journal | Rounds | Result | Recovered up to | Replay time |
|---|---|---|---|---|
| FileChannel | 4 | all identical | 9.64M commands | 178-278 ms |
| mmap | 3 | all identical, one with a real **torn tail** detected and cut | 5.24M commands | 154-352 ms |

Note that `kill -9` does not lose page-cache data (the kernel still has it). To test power loss you need a VM
you can hard-reset, or `dm-flakey`/`dm-log-writes`; that is listed as future work.

## Tests
* `JournalTest` (both implementations): round trip across 30+ segments, torn tail is cut and writing resumes,
  corruption before the end is fatal, a deleted segment is detected as a gap, compaction only deletes covered
  segments.
* `RecoveryTest`: snapshot restores the exact state *and* behaves identically afterwards (queue priority
  preserved); corrupt newest snapshot falls back to the older one; full pipeline run with snapshots and
  compaction recovers the same state as a direct run; torn tail loses only the torn record.

## Interview questions this phase prepares you for
* *What does fsync actually guarantee? fsync vs fdatasync? What is the page cache?*
* *Does `kill -9` lose data that was written but not fsynced?* (No; the kernel owns it. A power cut does.)
* *What is a torn write and how do you detect it?*
* *mmap vs write(): pros and cons?* (no syscall per append, page faults, fixed size, SIGBUS on full disk, unmapping)
* *What is group commit? Where else is it used?* (InnoDB redo log/binlog, Postgres WAL, Kafka)
* *How do you replace a file atomically?* (tmp + fsync + rename + fsync dir)
* *Why log inputs instead of outputs?* (determinism; outputs are derivable)
* *How long does recovery take and how do you bound it?* (snapshot interval; here ~0.2-0.35 s for up to 250k commands of replay)
* *What if the snapshot itself is corrupt?* (CRC + keep two + do not compact past the oldest kept)
