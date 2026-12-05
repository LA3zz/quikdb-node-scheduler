"""Core resource scheduling, admission control, and failure-detection engine."""

from __future__ import annotations

from .models import (
    DecisionEvent,
    NodeResources,
    SimulationSummary,
    TickSnapshot,
    Tier,
    Workload,
    WorkloadState,
)

TIER_CPU_WEIGHTS: dict[Tier, int] = {
    Tier.CRITICAL: 100,
    Tier.INTERACTIVE: 40,
    Tier.BATCH: 10,
}

ACTIVE_LOCAL_STATES = {WorkloadState.RUNNING, WorkloadState.THROTTLED}
WAITING_STATES = {WorkloadState.QUEUED, WorkloadState.PAUSED}


class QuikDBScheduler:
    """Three-tier priority scheduler with admission control and hybrid cloud offload."""

    def __init__(self, resources: NodeResources | None = None) -> None:
        self.resources = resources or NodeResources()
        self.tick: int = 0
        self.workloads: dict[str, Workload] = {}
        self.history: list[TickSnapshot] = []
        self.events: list[DecisionEvent] = []
        self.priority_inversions_detected: int = 0
        self.oom_protections_triggered: int = 0

    def submit(self, workload: Workload) -> None:
        if workload.id in self.workloads:
            raise ValueError(f"Duplicate workload id: {workload.id}")
        self.workloads[workload.id] = workload

    def inject_memory_spike(self, workload_id: str, extra_ram_mb: int) -> None:
        """Simulate an unannounced memory surge (e.g. AI KV-cache expansion)."""
        w = self.workloads[workload_id]
        w.ram_mb += extra_ram_mb
        if w.state in ACTIVE_LOCAL_STATES:
            w.allocated_ram_mb += extra_ram_mb
        self._record(
            "MEMORY_SPIKE",
            w.id,
            f"Process grew unexpectedly by +{extra_ram_mb} MB (now {w.ram_mb} MB)",
            severity="WARN",
        )

    def _record(
        self, action: str, workload_id: str, reason: str, severity: str = "INFO"
    ) -> DecisionEvent:
        ev = DecisionEvent(
            tick=self.tick,
            action=action,
            workload_id=workload_id,
            reason=reason,
            severity=severity,
        )
        self.events.append(ev)
        return ev

    def _local_ram_used(self) -> int:
        return sum(
            w.allocated_ram_mb
            for w in self.workloads.values()
            if w.state in ACTIVE_LOCAL_STATES
        )

    def _ram_pct(self) -> float:
        if self.resources.total_ram_mb <= 0:
            return 100.0
        return (self._local_ram_used() / self.resources.total_ram_mb) * 100.0

    def _has_active_db(self) -> bool:
        return any(
            w.tier == Tier.CRITICAL and w.state in (ACTIVE_LOCAL_STATES | WAITING_STATES)
            for w in self.workloads.values()
        )

    def _admit_arrivals(self) -> None:
        for w in self.workloads.values():
            if w.state == WorkloadState.PENDING and w.arrival_tick <= self.tick:
                w.state = WorkloadState.QUEUED
                w.effective_tier = w.tier
                self._record(
                    "ARRIVED",
                    w.id,
                    f"Queued {w.name} (tier={w.tier.name}, req={w.ram_mb} MB, {w.cpu_cores} cores)",
                )

    def _detect_and_mitigate_priority_inversion(self) -> None:
        """Detect when a paused/queued low-tier task holds a DB lock needed by CRITICAL."""
        if not self._has_active_db():
            return
        for w in self.workloads.values():
            if (
                w.state == WorkloadState.PAUSED
                and w.holds_db_lock
                and w.tier != Tier.CRITICAL
                and not w.priority_boosted
            ):
                self.priority_inversions_detected += 1
                w.priority_boosted = True
                w.effective_tier = Tier.CRITICAL
                self._record(
                    "PRIORITY_INVERSION",
                    w.id,
                    (
                        f"Paused {w.tier.name} task holds DB lock while DB is active; "
                        "temporarily boosting to CRITICAL to drain lock"
                    ),
                    severity="CRITICAL",
                )

    def _enforce_memory_pressure(self) -> None:
        """Protect CRITICAL DB workloads when local RAM exceeds high/critical thresholds."""
        ram_pct = self._ram_pct()

        # Hard OOM protection if any non-critical task pushes total RAM > 100%
        if ram_pct > 100.0:
            victims = sorted(
                (
                    w
                    for w in self.workloads.values()
                    if w.state in ACTIVE_LOCAL_STATES and w.tier != Tier.CRITICAL
                ),
                key=lambda x: (-int(x.effective_tier), -x.allocated_ram_mb),
            )
            for v in victims:
                if self._ram_pct() <= self.resources.critical_pressure_pct:
                    break
                self.oom_protections_triggered += 1
                if v.allow_cloud_offload:
                    v.state = WorkloadState.OFFLOADED_CLOUD
                    v.allocated_ram_mb = 0
                    v.allocated_cpu = 0.0
                    self._record(
                        "OOM_OFFLOAD",
                        v.id,
                        f"Node RAM >100% ({ram_pct:.1f}%); offloaded {v.name} to cloud fallback",
                        severity="CRITICAL",
                    )
                else:
                    v.state = WorkloadState.FAILED
                    v.allocated_ram_mb = 0
                    v.allocated_cpu = 0.0
                    self._record(
                        "OOM_KILL_PROTECTED",
                        v.id,
                        f"Terminated runaway {v.name} to prevent DB OOM crash",
                        severity="CRITICAL",
                    )

        # Critical pressure (>= 95%): pause BATCH, offload INTERACTIVE
        if self._ram_pct() >= self.resources.critical_pressure_pct:
            batch_active = [
                w
                for w in self.workloads.values()
                if w.state in ACTIVE_LOCAL_STATES
                and w.effective_tier == Tier.BATCH
                and not w.holds_db_lock
            ]
            for w in batch_active:
                if self._ram_pct() < self.resources.high_pressure_pct:
                    break
                w.state = WorkloadState.PAUSED
                w.allocated_ram_mb = 0
                w.allocated_cpu = 0.0
                w.preemptions += 1
                self._record(
                    "PREEMPT_PAUSE",
                    w.id,
                    f"Paused batch workload under critical RAM pressure ({self._ram_pct():.1f}%)",
                    severity="WARN",
                )

        if self._ram_pct() >= self.resources.critical_pressure_pct:
            ai_active = [
                w
                for w in self.workloads.values()
                if w.state in ACTIVE_LOCAL_STATES and w.effective_tier == Tier.INTERACTIVE
            ]
            for w in ai_active:
                if self._ram_pct() < self.resources.high_pressure_pct:
                    break
                if w.allow_cloud_offload:
                    w.state = WorkloadState.OFFLOADED_CLOUD
                    w.allocated_ram_mb = 0
                    w.allocated_cpu = 0.0
                    w.preemptions += 1
                    self._record(
                        "CLOUD_OFFLOAD",
                        w.id,
                        f"Offloaded {w.name} to cloud fallback to preserve DB headroom",
                        severity="WARN",
                    )
                else:
                    w.state = WorkloadState.PAUSED
                    w.allocated_ram_mb = 0
                    w.allocated_cpu = 0.0
                    w.preemptions += 1
                    self._record(
                        "PREEMPT_PAUSE",
                        w.id,
                        f"Paused {w.name} under critical RAM pressure",
                        severity="WARN",
                    )

        # High pressure (>= 85%): throttle BATCH memory to min_ram_mb
        if self._ram_pct() >= self.resources.high_pressure_pct:
            for w in self.workloads.values():
                if (
                    w.state == WorkloadState.RUNNING
                    and w.effective_tier == Tier.BATCH
                    and w.min_ram_mb is not None
                    and w.allocated_ram_mb > w.min_ram_mb
                ):
                    w.allocated_ram_mb = w.min_ram_mb
                    w.state = WorkloadState.THROTTLED
                    self._record(
                        "THROTTLE",
                        w.id,
                        f"Capped {w.name} RAM to floor ({w.min_ram_mb} MB) at {self._ram_pct():.1f}% node RAM",
                        severity="WARN",
                    )

    def _apply_anti_starvation_aging(self) -> None:
        for w in self.workloads.values():
            if w.state in WAITING_STATES:
                w.wait_ticks += 1
                if (
                    w.effective_tier == Tier.BATCH
                    and w.wait_ticks >= self.resources.starvation_threshold_ticks
                ):
                    w.effective_tier = Tier.INTERACTIVE
                    self._record(
                        "AGING_PROMOTE",
                        w.id,
                        (
                            f"Promoted {w.name} to INTERACTIVE after waiting "
                            f"{w.wait_ticks} ticks (anti-starvation)"
                        ),
                    )

    def _admit_waiting_workloads(self) -> None:
        waiting = sorted(
            (w for w in self.workloads.values() if w.state in WAITING_STATES),
            key=lambda x: (int(x.effective_tier), x.arrival_tick, x.id),
        )
        for w in waiting:
            used = self._local_ram_used()

            if w.effective_tier == Tier.CRITICAL:
                # Preempt lower-tier workloads if needed to fit CRITICAL
                if used + w.ram_mb > self.resources.total_ram_mb:
                    preemptables = sorted(
                        (
                            x
                            for x in self.workloads.values()
                            if x.state in ACTIVE_LOCAL_STATES
                            and x.effective_tier > Tier.CRITICAL
                        ),
                        key=lambda x: (-int(x.effective_tier), -x.allocated_ram_mb),
                    )
                    for p in preemptables:
                        if self._local_ram_used() + w.ram_mb <= self.resources.total_ram_mb:
                            break
                        p.state = WorkloadState.PAUSED
                        p.allocated_ram_mb = 0
                        p.allocated_cpu = 0.0
                        p.preemptions += 1
                        self._record(
                            "PREEMPT_FOR_CRITICAL",
                            p.id,
                            f"Preempted {p.name} to guarantee RAM for {w.name}",
                            severity="WARN",
                        )

                if self._local_ram_used() + w.ram_mb <= self.resources.total_ram_mb:
                    w.state = WorkloadState.RUNNING
                    w.allocated_ram_mb = w.ram_mb
                    self._record(
                        "ADMIT_CRITICAL",
                        w.id,
                        f"Running {w.name} with guaranteed {w.ram_mb} MB RAM",
                    )
                continue

            # Non-critical workloads must respect DB headroom
            ceiling = self.resources.usable_non_db_ceiling_mb
            if w.effective_tier == Tier.INTERACTIVE:
                if used + w.ram_mb <= ceiling:
                    w.state = WorkloadState.RUNNING
                    w.allocated_ram_mb = w.ram_mb
                    self._record(
                        "ADMIT_LOCAL",
                        w.id,
                        f"Running {w.name} locally ({w.ram_mb} MB RAM)",
                    )
                elif w.allow_cloud_offload:
                    w.state = WorkloadState.OFFLOADED_CLOUD
                    w.allocated_ram_mb = 0
                    w.allocated_cpu = 0.0
                    self._record(
                        "CLOUD_OFFLOAD",
                        w.id,
                        (
                            f"Insufficient local headroom for {w.name} "
                            f"(used={used} MB, ceiling={ceiling} MB); routed to cloud fallback"
                        ),
                        severity="WARN",
                    )
            else:
                # BATCH: can admit at full RAM if roomy, or min_ram_mb throttled
                if used + w.ram_mb <= ceiling and self._ram_pct() < self.resources.high_pressure_pct:
                    w.state = WorkloadState.RUNNING
                    w.allocated_ram_mb = w.ram_mb
                    self._record(
                        "ADMIT_LOCAL",
                        w.id,
                        f"Running {w.name} locally ({w.ram_mb} MB RAM)",
                    )
                elif (
                    w.min_ram_mb is not None
                    and used + w.min_ram_mb <= ceiling
                    and self._ram_pct() < self.resources.high_pressure_pct
                ):
                    w.state = WorkloadState.THROTTLED
                    w.allocated_ram_mb = w.min_ram_mb
                    self._record(
                        "ADMIT_THROTTLED",
                        w.id,
                        f"Admitted {w.name} throttled at floor {w.min_ram_mb} MB",
                    )

    def _allocate_cpu_shares(self) -> float:
        active = [w for w in self.workloads.values() if w.state in ACTIVE_LOCAL_STATES]
        if not active:
            return 0.0

        total_cpu = self.resources.total_cpu_cores
        total_demand = sum(w.cpu_cores for w in active)

        if total_demand <= total_cpu:
            for w in active:
                w.allocated_cpu = w.cpu_cores
        else:
            # Weighted fair-share allocation capped at each workload's demand
            remaining_cpu = total_cpu
            unassigned = list(active)
            for w in active:
                w.allocated_cpu = 0.0

            while unassigned and remaining_cpu > 1e-6:
                weight_sum = sum(TIER_CPU_WEIGHTS[w.effective_tier] for w in unassigned)
                next_round: list[Workload] = []
                distributed = 0.0
                for w in unassigned:
                    share = remaining_cpu * (TIER_CPU_WEIGHTS[w.effective_tier] / weight_sum)
                    needed = w.cpu_cores - w.allocated_cpu
                    if share >= needed - 1e-6:
                        w.allocated_cpu += needed
                        distributed += needed
                    else:
                        w.allocated_cpu += share
                        distributed += share
                        next_round.append(w)
                if distributed < 1e-6:
                    break
                remaining_cpu -= distributed
                unassigned = next_round

            for w in active:
                if w.effective_tier == Tier.BATCH and w.allocated_cpu < w.cpu_cores * 0.9:
                    w.state = WorkloadState.THROTTLED

        return sum(w.allocated_cpu for w in active)

    def _compute_db_p99_ms(self, used_cpu: float) -> float:
        db_active = any(
            w.tier == Tier.CRITICAL and w.state in ACTIVE_LOCAL_STATES
            for w in self.workloads.values()
        )
        if not db_active:
            return 0.0
        ram_pct = self._ram_pct()
        cpu_pct = (used_cpu / self.resources.total_cpu_cores) * 100.0
        latency = 4.2
        if ram_pct > self.resources.high_pressure_pct:
            latency += (ram_pct - self.resources.high_pressure_pct) * 1.4
        if cpu_pct > 90.0:
            latency += (cpu_pct - 90.0) * 0.6
        return round(latency, 2)

    def _advance_workloads(self) -> None:
        for w in self.workloads.values():
            if w.state in ACTIVE_LOCAL_STATES:
                progress = min(1.0, w.allocated_cpu / max(0.1, w.cpu_cores))
                w.remaining_work = max(0.0, w.remaining_work - progress)
                if w.remaining_work <= 1e-6:
                    w.state = WorkloadState.COMPLETED
                    w.allocated_ram_mb = 0
                    w.allocated_cpu = 0.0
                    w.holds_db_lock = False
                    self._record("COMPLETED", w.id, f"{w.name} finished locally")
            elif w.state == WorkloadState.OFFLOADED_CLOUD:
                w.offloaded_ticks += 1
                w.remaining_work = max(0.0, w.remaining_work - 1.0)
                if w.remaining_work <= 1e-6:
                    w.state = WorkloadState.COMPLETED
                    self._record(
                        "COMPLETED_CLOUD",
                        w.id,
                        f"{w.name} completed via public cloud fallback",
                    )

    def step(self) -> TickSnapshot:
        """Advance the simulation by one tick."""
        events_start = len(self.events)

        self._admit_arrivals()
        self._detect_and_mitigate_priority_inversion()
        self._enforce_memory_pressure()
        self._apply_anti_starvation_aging()
        self._admit_waiting_workloads()
        used_cpu = self._allocate_cpu_shares()
        db_p99 = self._compute_db_p99_ms(used_cpu)
        self._advance_workloads()

        snapshot = TickSnapshot(
            tick=self.tick,
            used_ram_mb=self._local_ram_used(),
            total_ram_mb=self.resources.total_ram_mb,
            ram_pct=round(self._ram_pct(), 1),
            used_cpu=round(used_cpu, 2),
            total_cpu=self.resources.total_cpu_cores,
            db_p99_ms=db_p99,
            running_ids=[
                w.id for w in self.workloads.values() if w.state == WorkloadState.RUNNING
            ],
            throttled_ids=[
                w.id for w in self.workloads.values() if w.state == WorkloadState.THROTTLED
            ],
            paused_ids=[
                w.id for w in self.workloads.values() if w.state == WorkloadState.PAUSED
            ],
            queued_ids=[
                w.id for w in self.workloads.values() if w.state == WorkloadState.QUEUED
            ],
            offloaded_ids=[
                w.id
                for w in self.workloads.values()
                if w.state == WorkloadState.OFFLOADED_CLOUD
            ],
            events=self.events[events_start:],
        )
        self.history.append(snapshot)
        self.tick += 1
        return snapshot

    def summary(self) -> SimulationSummary:
        db_latencies = [s.db_p99_ms for s in self.history if s.db_p99_ms > 0]
        return SimulationSummary(
            total_ticks=len(self.history),
            completed_count=sum(
                1 for w in self.workloads.values() if w.state == WorkloadState.COMPLETED
            ),
            failed_count=sum(
                1 for w in self.workloads.values() if w.state == WorkloadState.FAILED
            ),
            offloaded_count=sum(
                1 for w in self.workloads.values() if w.offloaded_ticks > 0
            ),
            total_preemptions=sum(w.preemptions for w in self.workloads.values()),
            priority_inversions_detected=self.priority_inversions_detected,
            oom_protections_triggered=self.oom_protections_triggered,
            max_ram_pct=max((s.ram_pct for s in self.history), default=0.0),
            max_db_p99_ms=max(db_latencies, default=0.0),
            avg_db_p99_ms=round(sum(db_latencies) / len(db_latencies), 2)
            if db_latencies
            else 0.0,
            db_sla_breaches=sum(1 for lat in db_latencies if lat > 25.0),
        )
