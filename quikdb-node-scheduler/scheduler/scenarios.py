"""Pre-built contention scenarios for testing and live demonstration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .engine import QuikDBScheduler
from .models import NodeResources, Tier, Workload


@dataclass
class ScenarioSpec:
    name: str
    description: str
    ticks: int
    resources: NodeResources
    workloads: list[Workload]
    spike_hooks: dict[int, tuple[str, int]]  # tick -> (workload_id, extra_ram_mb)


def build_normal() -> ScenarioSpec:
    return ScenarioSpec(
        name="normal",
        description="Healthy baseline: Postgres DB + small app build + light AI query.",
        ticks=8,
        resources=NodeResources(total_ram_mb=16384, total_cpu_cores=8.0),
        workloads=[
            Workload("db-pg", "Postgres Core", Tier.CRITICAL, ram_mb=4096, cpu_cores=2.0, duration_ticks=8),
            Workload("ai-7b", "Local LLM (7B)", Tier.INTERACTIVE, ram_mb=6144, cpu_cores=3.0, duration_ticks=5, arrival_tick=1, allow_cloud_offload=True),
            Workload("ci-build", "Next.js App Build", Tier.BATCH, ram_mb=2048, min_ram_mb=1024, cpu_cores=2.0, duration_ticks=4, arrival_tick=2),
        ],
        spike_hooks={},
    )


def build_contention_storm() -> ScenarioSpec:
    return ScenarioSpec(
        name="contention-storm",
        description=(
            "DB + heavy CI build + two AI inference bursts hit simultaneously on 16 GB node; "
            "scheduler protects DB, throttles build, and offloads excess AI to cloud."
        ),
        ticks=12,
        resources=NodeResources(total_ram_mb=16384, total_cpu_cores=8.0),
        workloads=[
            Workload("db-pg", "Postgres Core", Tier.CRITICAL, ram_mb=4096, cpu_cores=3.0, duration_ticks=12),
            Workload("ci-build", "Docker + Vite Build", Tier.BATCH, ram_mb=4096, min_ram_mb=1536, cpu_cores=4.0, duration_ticks=5, arrival_tick=1),
            Workload("ai-7b", "Local LLM (7B)", Tier.INTERACTIVE, ram_mb=6144, cpu_cores=4.0, duration_ticks=4, arrival_tick=2, allow_cloud_offload=True),
            Workload("ai-14b", "Code Model (14B)", Tier.INTERACTIVE, ram_mb=8192, cpu_cores=4.0, duration_ticks=4, arrival_tick=3, allow_cloud_offload=True),
        ],
        spike_hooks={},
    )


def build_starvation_test() -> ScenarioSpec:
    return ScenarioSpec(
        name="starvation-test",
        description=(
            "Back-to-back AI bursts saturate RAM; anti-starvation aging promotes queued "
            "app build after 5 ticks so CI does not stall indefinitely."
        ),
        ticks=14,
        resources=NodeResources(total_ram_mb=16384, total_cpu_cores=8.0, starvation_threshold_ticks=5),
        workloads=[
            Workload("db-pg", "Postgres Core", Tier.CRITICAL, ram_mb=4096, cpu_cores=2.0, duration_ticks=14),
            Workload("ai-burst-1", "AI Summary Batch 1", Tier.INTERACTIVE, ram_mb=9216, cpu_cores=4.0, duration_ticks=5, arrival_tick=0, allow_cloud_offload=False),
            Workload("ci-build", "Backend Test Suite", Tier.BATCH, ram_mb=3072, min_ram_mb=1536, cpu_cores=3.0, duration_ticks=3, arrival_tick=1),
            Workload("ai-burst-2", "AI Summary Batch 2", Tier.INTERACTIVE, ram_mb=9216, cpu_cores=4.0, duration_ticks=5, arrival_tick=4, allow_cloud_offload=True),
        ],
        spike_hooks={},
    )


def build_priority_inversion() -> ScenarioSpec:
    return ScenarioSpec(
        name="priority-inversion",
        description=(
            "Failure mode demo: paused app build holds a DB migration lock while DB is active; "
            "watchdog detects inversion and temporarily boosts build to release lock."
        ),
        ticks=10,
        resources=NodeResources(total_ram_mb=16384, total_cpu_cores=8.0),
        workloads=[
            Workload("ci-migrate", "DB Schema Migration", Tier.BATCH, ram_mb=3072, min_ram_mb=1024, cpu_cores=2.0, duration_ticks=4, arrival_tick=0, holds_db_lock=True),
            Workload("ai-heavy", "Local LLM (14B)", Tier.INTERACTIVE, ram_mb=10240, cpu_cores=4.0, duration_ticks=5, arrival_tick=1, allow_cloud_offload=True),
            Workload("db-pg", "Postgres Core", Tier.CRITICAL, ram_mb=4096, cpu_cores=3.0, duration_ticks=8, arrival_tick=2),
        ],
        spike_hooks={},
    )


def build_oom_spike() -> ScenarioSpec:
    return ScenarioSpec(
        name="oom-spike",
        description=(
            "Failure mode demo: local AI model experiences an unannounced +7 GB KV-cache spike; "
            "scheduler triggers emergency offload/termination to prevent DB OOM crash."
        ),
        ticks=10,
        resources=NodeResources(total_ram_mb=16384, total_cpu_cores=8.0),
        workloads=[
            Workload("db-pg", "Postgres Core", Tier.CRITICAL, ram_mb=4096, cpu_cores=2.0, duration_ticks=10),
            Workload("ai-rogue", "Local AI (Unbounded)", Tier.INTERACTIVE, ram_mb=6144, cpu_cores=4.0, duration_ticks=6, arrival_tick=1, allow_cloud_offload=False),
            Workload("ci-build", "Frontend Build", Tier.BATCH, ram_mb=2048, min_ram_mb=1024, cpu_cores=2.0, duration_ticks=4, arrival_tick=1),
        ],
        spike_hooks={4: ("ai-rogue", 7168)},
    )


SCENARIOS: dict[str, Callable[[], ScenarioSpec]] = {
    "normal": build_normal,
    "contention-storm": build_contention_storm,
    "starvation-test": build_starvation_test,
    "priority-inversion": build_priority_inversion,
    "oom-spike": build_oom_spike,
}


def run_scenario(spec: ScenarioSpec) -> tuple[QuikDBScheduler, list]:
    sched = QuikDBScheduler(spec.resources)
    for w in spec.workloads:
        sched.submit(w)
    snapshots = []
    for t in range(spec.ticks):
        if t in spec.spike_hooks:
            wid, delta = spec.spike_hooks[t]
            sched.inject_memory_spike(wid, delta)
        snapshots.append(sched.step())
    return sched, snapshots
