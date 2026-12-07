# Phase 7 — Cloud deployment (AWS) and OS tuning

## What is provided (you run it with your own AWS account)
| File | What it does |
|---|---|
| `deploy/aws/main.tf` | Terraform: one `c6i.xlarge` (Ubuntu 24.04), a security group open only to **your IP**, a separate gp3 EBS data volume, IMDSv2 only; outputs the URLs |
| `deploy/aws/cloud-init.yaml` | first boot: Docker, format + mount the data volume (Docker's data root lives on it), sysctl tuning, THP off, clone the repo, `docker compose up` |
| `scripts/deploy-aws.sh` | `deploy-aws.sh <key-pair>` / `deploy-aws.sh destroy` |
| `deploy/os-tuning.sh` | host tuning for a latency-sensitive JVM, with comments |

```bash
aws configure                          # your credentials
scripts/deploy-aws.sh my-key-pair      # ~5 min first boot, then open the printed dashboard URL
scripts/deploy-aws.sh destroy          # stop paying
```
**Not run from this container** (no AWS account or Terraform here); CI runs `terraform fmt`/`validate`.
Cost: an always-on c6i.xlarge in ap-south-1 is roughly USD 4–5/day plus the volume; destroy when finished.

## Why these choices
- **One instance + compose, not Kubernetes/ECS.** The engine is a single writer by design; it scales up (faster
  core) not out. Orchestration would add network hops and noise without adding throughput. The scale-out story is
  sharding by symbol: one engine per group of symbols, each with its own journal.
- **c6i, not t3.** Burstable instances spend CPU credits; when they run out you are throttled mid-benchmark.
- **Separate EBS volume.** The journal, snapshots and MySQL data outlive the instance: terminate it, attach the
  volume to a new one, and recovery replays from there.
- **EBS fsync is a network round trip.** Expect `fsync` in the hundreds of µs to milliseconds (local NVMe in
  phase 3: p50 ~161 µs). Group commit matters even more: commands per fsync rises when fsync gets slower. Run
  `FsyncHarness` and `PipelineLatencyHarness --journal=channel-batch` on the instance and compare with phase 3.
- **Instance store (i4i) or io2 Block Express** would be the next step for journal latency; a real exchange
  also replicates the journal to a standby machine before acknowledging (synchronous replication).
- **Managed MySQL (RDS) alternative:** point `EXCHANGE_DB_URL` at RDS and drop the `mysql` service. You gain backups
  and failover; you add a network hop per write batch (fine, because writes are batched and off the critical path).

## OS tuning (deploy/os-tuning.sh) and the concept behind each line
| Setting | Concept |
|---|---|
| `vm.swappiness=1` | virtual memory: a heap page swapped out turns a 100 ns access into a ms-scale page fault |
| THP `never` | huge pages reduce TLB misses, but background compaction / khugepaged can stall the process |
| `somaxconn`, `tcp_max_syn_backlog` | kernel accept queue behind `listen(backlog)` in the gateway |
| `dirty_background_ratio` / `dirty_ratio` | page cache writeback: smaller, earlier flushes → less variable `fsync` |
| CPU governor `performance` | no frequency ramp-up delay after idle |
| `ulimit -n` | each socket, segment file and DB connection is a file descriptor |
| `isolcpus`, `nohz_full`, `taskset`, IRQ affinity | keep the scheduler, timer ticks and interrupts off the engine's core; pair with the busy-spin wait strategy from phase 2 |

## How to verify a deployment
1. Dashboard loads; `curl http://<ip>:8080/api/health` → `UP`.
2. Load from your laptop: `LoadGenerator --host=<ip> --mid=100000 --rate=5000` (latency now includes the internet).
   For engine numbers, run the load generator *on the instance* (or a second instance in the same placement group).
3. Grafana (`:3000`, dashboard "Exchange"): throughput, p50/p99/p99.9, MySQL lag, GC pauses.
4. Resilience: `sudo docker kill -s KILL exchange-exchange-1` under load, wait for the restart (`restart:
   unless-stopped`), then `curl :8080/api/reconciliation` → `"ok":true`.

## Interview questions
- Why does your single-threaded engine not need Kubernetes? How would you scale it? (shard by symbol)
- What is the latency of `fsync` on EBS vs local NVMe, and how does group commit respond?
- What would you add for high availability? (journal replication to a hot standby, sequence-numbered failover)
- Why is THP disabled for latency-sensitive services but recommended for some databases?
