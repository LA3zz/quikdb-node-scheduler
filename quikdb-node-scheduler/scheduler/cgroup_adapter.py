"""Translates QuikDB Node scheduler policies into Linux cgroup v2 enforcement rules."""

from __future__ import annotations

from dataclasses import dataclass

from .models import NodeResources, Tier, Workload


@dataclass(frozen=True)
class CgroupPolicy:
    """Concrete Linux cgroup v2 resource limits for a workload slice."""

    slice_name: str
    cpu_weight: int
    memory_min_mb: int | None
    memory_high_mb: int
    memory_max_mb: int
    oom_score_adj: int

    def to_systemd_run_cmd(self, command: str) -> str:
        props = [
            f"-p CPUWeight={self.cpu_weight}",
            f"-p MemoryHigh={self.memory_high_mb}M",
            f"-p MemoryMax={self.memory_max_mb}M",
            f"-p OOMScoreAdjust={self.oom_score_adj}",
        ]
        if self.memory_min_mb is not None:
            props.insert(1, f"-p MemoryMin={self.memory_min_mb}M")
        return f"systemd-run --scope --slice={self.slice_name} {' '.join(props)} {command}"


def build_cgroup_policy(workload: Workload, resources: NodeResources) -> CgroupPolicy:
    """Generate cgroup v2 limits matching the workload's tier."""
    if workload.tier == Tier.CRITICAL:
        return CgroupPolicy(
            slice_name="quikdb-critical.slice",
            cpu_weight=1000,
            memory_min_mb=workload.ram_mb,
            memory_high_mb=workload.ram_mb + resources.db_headroom_mb,
            memory_max_mb=resources.total_ram_mb,
            oom_score_adj=-900,
        )
    if workload.tier == Tier.INTERACTIVE:
        return CgroupPolicy(
            slice_name="quikdb-interactive.slice",
            cpu_weight=400,
            memory_min_mb=None,
            memory_high_mb=workload.ram_mb,
            memory_max_mb=min(
                resources.usable_non_db_ceiling_mb,
                int(workload.ram_mb * 1.1),
            ),
            oom_score_adj=200,
        )
    floor = workload.min_ram_mb or workload.ram_mb
    return CgroupPolicy(
        slice_name="quikdb-batch.slice",
        cpu_weight=100,
        memory_min_mb=None,
        memory_high_mb=floor,
        memory_max_mb=workload.ram_mb,
        oom_score_adj=800,
    )
