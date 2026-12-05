"""Data models for the QuikDB Node resource scheduler."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum, IntEnum


class Tier(IntEnum):
    """Scheduling priority tiers (lower numeric value = higher priority)."""

    CRITICAL = 1     # Production databases (must never be OOM-killed or starved)
    INTERACTIVE = 2  # Local AI inference / user-facing APIs
    BATCH = 3        # App builds, CI pipelines, background indexing


class WorkloadState(str, Enum):
    """Lifecycle states of a managed workload on QuikDB Node."""

    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    THROTTLED = "THROTTLED"
    PAUSED = "PAUSED"
    OFFLOADED_CLOUD = "OFFLOADED_CLOUD"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass
class NodeResources:
    """Hardware and policy thresholds for a compact QuikDB Node."""

    total_ram_mb: int = 16384
    total_cpu_cores: float = 8.0
    db_headroom_mb: int = 2048
    high_pressure_pct: float = 85.0
    critical_pressure_pct: float = 95.0
    starvation_threshold_ticks: int = 5

    @property
    def usable_non_db_ceiling_mb(self) -> int:
        return max(0, self.total_ram_mb - self.db_headroom_mb)


@dataclass
class Workload:
    """Represents a database, AI model, or application build running on the node."""

    id: str
    name: str
    tier: Tier
    ram_mb: int
    cpu_cores: float
    duration_ticks: int
    arrival_tick: int = 0
    min_ram_mb: int | None = None
    allow_cloud_offload: bool = False
    holds_db_lock: bool = False
    state: WorkloadState = WorkloadState.PENDING
    allocated_ram_mb: int = 0
    allocated_cpu: float = 0.0
    remaining_work: float = 0.0
    wait_ticks: int = 0
    effective_tier: Tier = Tier.BATCH
    preemptions: int = 0
    offloaded_ticks: int = 0
    priority_boosted: bool = False

    def __post_init__(self) -> None:
        if self.min_ram_mb is None:
            self.min_ram_mb = max(256, self.ram_mb // 2)
        self.remaining_work = float(self.duration_ticks)
        self.effective_tier = self.tier


@dataclass
class DecisionEvent:
    """Auditable scheduler action taken at a specific tick."""

    tick: int
    action: str
    workload_id: str
    reason: str
    severity: str = "INFO"  # INFO, WARN, CRITICAL


@dataclass
class TickSnapshot:
    """Telemetry captured at the end of each scheduler tick."""

    tick: int
    used_ram_mb: int
    total_ram_mb: int
    ram_pct: float
    used_cpu: float
    total_cpu: float
    db_p99_ms: float
    running_ids: list[str]
    throttled_ids: list[str]
    paused_ids: list[str]
    queued_ids: list[str]
    offloaded_ids: list[str]
    events: list[DecisionEvent] = field(default_factory=list)


@dataclass
class SimulationSummary:
    """End-of-run metrics summarizing scheduler behavior and failure-mode counters."""

    total_ticks: int
    completed_count: int
    failed_count: int
    offloaded_count: int
    total_preemptions: int
    priority_inversions_detected: int
    oom_protections_triggered: int
    max_ram_pct: float
    max_db_p99_ms: float
    avg_db_p99_ms: float
    db_sla_breaches: int
