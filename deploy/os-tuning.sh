#!/usr/bin/env bash
# Host tuning for a latency-sensitive JVM service (run as root on the machine you benchmark on).
# Every line is an OS concept; docs/phase-7-cloud-deployment.md explains them. Measure before and after.
set -euo pipefail
sysctl -w vm.swappiness=1                    # a page fault to swap costs milliseconds: keep the heap in RAM
echo never > /sys/kernel/mm/transparent_hugepage/enabled   # THP compaction stalls -> latency spikes
sysctl -w net.core.somaxconn=4096            # accept queue for the gateway's listen backlog (1024 in code)
sysctl -w vm.dirty_background_ratio=5        # start page-cache writeback early: smaller fsync bursts
sysctl -w vm.dirty_ratio=10
if command -v cpupower >/dev/null; then cpupower frequency-set -g performance || true; fi  # no clock ramp-up
ulimit -n 65536                              # file descriptors: one per TCP session + journal + MySQL pool
# CPU isolation (needs a reboot, kernel cmdline): isolcpus=2,3 nohz_full=2,3 rcu_nocbs=2,3, then pin the
# engine thread:  taskset -c 2 java ...   (or a thread-affinity library). Interrupts: set /proc/irq/*/smp_affinity
# away from those cores. On shared cloud vCPUs the gain is smaller than on bare metal - measure it.
echo "tuned: swappiness=$(sysctl -n vm.swappiness) thp=$(cat /sys/kernel/mm/transparent_hugepage/enabled)"
