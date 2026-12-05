# QuikDB Node Resource Scheduler

A lightweight, zero-dependency Python prototype demonstrating **3-tier resource scheduling, memory admission control, hybrid cloud offloading, and failure-mode mitigation** for **QuikDB Node**—a compact on-premises office server running a production database, CI/application builds, and local AI inference simultaneously.

## Why This Tests the Riskiest Idea

On a compact 16 GB / 8-core office node, a database, an application build, and an AI model all compete for RAM and CPU at the same time. Without strict isolation and admission control, an AI model's KV-cache or a parallel compiler build can trigger Linux OOM kills against the database or spike p99 query latency.

This prototype validates:
1. **3-Tier Priority & Admission Control**
   - **Tier 1 (`CRITICAL` — Production DB):** Guaranteed RAM floor (`min_ram`), reserved node headroom (`2048 MB` by default), highest CPU weight (`1000`), and never preempted.
   - **Tier 2 (`INTERACTIVE` — Local AI Inference):** Admitted only if `used_ram + request_ram <= total_ram - db_headroom`; otherwise routed automatically to **public cloud fallback** (`OFFLOADED_CLOUD`).
   - **Tier 3 (`BATCH` — App Builds / CI):** Runs elastically when headroom is free; throttled at `>=85%` RAM and paused/preempted first at `>=95%` RAM.
2. **Weighted Fair-Share CPU Allocation:** Distributes CPU cores by tier weight (`100 : 40 : 10`) when total demand exceeds physical cores.
3. **Explicit Failure-Mode Handling:**
   - **Starvation Prevention:** Queued batch builds waiting `>= 5` ticks are promoted to `INTERACTIVE` via aging so CI never stalls forever.
   - **Priority Inversion Watchdog:** Detects when a paused low-tier task holds a DB migration lock while the DB is active, temporarily boosting it to `CRITICAL` to drain the lock.
   - **Runaway Memory / OOM Spike Protection:** Terminates or offloads runaway non-critical processes when local RAM exceeds `100%` before the kernel OOM-killer hits Postgres.
4. **Linux `cgroup v2` Policy Translation:** Generates real `systemd-run` / cgroup v2 enforcement commands (`MemoryMin`, `MemoryHigh`, `MemoryMax`, `CPUWeight`, `OOMScoreAdjust`).

## Quick Start

Requires **Python 3.10+** (standard library only, no `pip install` needed).

```bash
# Run the default contention storm demo (DB + App Build + 2 AI models)
python3 -m scheduler.cli --scenario contention-storm

# Run with a 0.6s per-tick pause (ideal for live screen recording)
python3 -m scheduler.cli --scenario contention-storm --delay 0.6

# Print the corresponding Linux cgroup v2 systemd-run commands
python3 -m scheduler.cli --scenario contention-storm --emit-cgroups

# Run all 5 scenarios (normal, contention-storm, starvation-test, priority-inversion, oom-spike)
python3 -m scheduler.cli --scenario all

# Run the unit test suite
python3 -m unittest discover -s tests -v
```

## Scenarios Included

| Scenario | What It Demonstrates |
| :--- | :--- |
| `normal` | Healthy baseline with Postgres, a 7B local LLM, and a Next.js build |
| `contention-storm` | Simultaneous DB, heavy build, and 7B + 14B AI models; shows throttling + cloud offload |
| `starvation-test` | Continuous AI bursts; verifies anti-starvation aging promotes queued builds |
| `priority-inversion` | Paused build holding a DB lock; watchdog detects inversion and boosts it |
| `oom-spike` | Sudden +7 GB AI memory spike; emergency OOM protection saves the database |

## Project Structure

```text
quikdb-node-scheduler/
├── README.md
├── pyproject.toml
├── .gitignore
├── scheduler/
│   ├── __init__.py
│   ├── models.py          # Tier, Workload, NodeResources, telemetry models
│   ├── engine.py          # Admission control, fair-share CPU, aging, watchdogs
│   ├── cgroup_adapter.py  # Translates tier policies to Linux cgroup v2 commands
│   ├── scenarios.py       # 5 reproducible contention & failure-mode scenarios
│   └── cli.py             # Terminal telemetry & demo runner
└── tests/
    └── test_scheduler.py  # Automated unit tests
```
