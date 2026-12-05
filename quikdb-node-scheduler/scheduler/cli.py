"""Command-line interface and visual telemetry renderer for QuikDB Node Scheduler."""

from __future__ import annotations

import argparse
import time

from .cgroup_adapter import build_cgroup_policy
from .models import NodeResources
from .scenarios import SCENARIOS, run_scenario


def _bar(pct: float, width: int = 20) -> str:
    clamped = max(0.0, min(100.0, pct))
    filled = int(round((clamped / 100.0) * width))
    return "#" * filled + "-" * (width - filled)


def _color(text: str, code: str, use_color: bool) -> str:
    if not use_color:
        return text
    return f"\033[{code}m{text}\033[0m"


def _render_scenario(name: str, ram_gb: int, cpu_cores: float, emit_cgroups: bool, delay: float, use_color: bool) -> None:
    spec = SCENARIOS[name]()
    spec.resources = NodeResources(
        total_ram_mb=ram_gb * 1024,
        total_cpu_cores=cpu_cores,
        db_headroom_mb=min(2048, (ram_gb * 1024) // 8),
        starvation_threshold_ticks=spec.resources.starvation_threshold_ticks,
    )

    print(_color(f"\n=== QuikDB Node Scheduler :: Scenario '{spec.name}' ===", "1;36", use_color))
    print(f"Description : {spec.description}")
    print(
        f"Node Budget : {spec.resources.total_ram_mb} MB RAM ({ram_gb} GB) | "
        f"{spec.resources.total_cpu_cores:.1f} CPU cores | "
        f"DB Headroom: {spec.resources.db_headroom_mb} MB"
    )

    if emit_cgroups:
        print(_color("\n[Linux cgroup v2 Enforcement Policies]", "1;33", use_color))
        for w in spec.workloads:
            policy = build_cgroup_policy(w, spec.resources)
            print(f"  {w.id:<12} -> {policy.to_systemd_run_cmd(w.name.lower().replace(' ', '-'))}")

    print()
    sched, snapshots = run_scenario(spec)

    for snap in snapshots:
        ram_color = "32"
        if snap.ram_pct >= 95.0:
            ram_color = "31"
        elif snap.ram_pct >= 85.0:
            ram_color = "33"

        cpu_pct = (snap.used_cpu / snap.total_cpu) * 100.0 if snap.total_cpu else 0.0
        ram_str = _color(f"[{_bar(snap.ram_pct)}] {snap.ram_pct:5.1f}%", ram_color, use_color)
        cpu_str = f"[{_bar(cpu_pct, 12)}] {snap.used_cpu:4.1f}/{snap.total_cpu:.1f}c"
        print(
            f"T{snap.tick:02d} | RAM {ram_str} ({snap.used_ram_mb:5d}/{snap.total_ram_mb} MB) | "
            f"CPU {cpu_str} | DB p99: {snap.db_p99_ms:5.1f} ms"
        )
        print(
            f"    | run={snap.running_ids} thr={snap.throttled_ids} "
            f"paused={snap.paused_ids} queue={snap.queued_ids} cloud={snap.offloaded_ids}"
        )
        for ev in snap.events:
            sev_code = "31" if ev.severity == "CRITICAL" else ("33" if ev.severity == "WARN" else "36")
            tag = _color(f"[{ev.severity:<8}]", sev_code, use_color)
            print(f"    -> {tag} {ev.action:<21} {ev.workload_id:<12} : {ev.reason}")
        if delay > 0:
            time.sleep(delay)

    s = sched.summary()
    print(_color("\n--- Summary ---", "1;32", use_color))
    print(
        f"Ticks: {s.total_ticks} | Completed: {s.completed_count}/{len(sched.workloads)} | "
        f"Failed/OOM-Killed: {s.failed_count} | Cloud-Offloaded: {s.offloaded_count}"
    )
    print(
        f"Preemptions: {s.total_preemptions} | Priority Inversions Detected: {s.priority_inversions_detected} | "
        f"OOM Protections: {s.oom_protections_triggered}"
    )
    print(
        f"Peak RAM: {s.max_ram_pct:.1f}% | DB p99 Avg/Max: {s.avg_db_p99_ms:.2f} / {s.max_db_p99_ms:.2f} ms | "
        f"DB SLA Breaches (>25 ms): {s.db_sla_breaches}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="quikdb-scheduler",
        description="QuikDB Node 3-tier resource scheduler & contention simulator.",
    )
    parser.add_argument(
        "--scenario",
        choices=[*SCENARIOS.keys(), "all"],
        default="contention-storm",
        help="Contention scenario to run (default: contention-storm).",
    )
    parser.add_argument("--ram-gb", type=int, default=16, help="Total node RAM in GB (default: 16).")
    parser.add_argument("--cpu-cores", type=float, default=8.0, help="Total node CPU cores (default: 8.0).")
    parser.add_argument("--emit-cgroups", action="store_true", help="Print Linux cgroup v2 systemd-run commands.")
    parser.add_argument("--delay", type=float, default=0.0, help="Seconds to pause between ticks for live demos.")
    parser.add_argument("--no-color", action="store_true", help="Disable ANSI colors.")
    args = parser.parse_args(argv)

    use_color = not args.no_color
    targets = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    for name in targets:
        _render_scenario(
            name=name,
            ram_gb=args.ram_gb,
            cpu_cores=args.cpu_cores,
            emit_cgroups=args.emit_cgroups,
            delay=args.delay,
            use_color=use_color,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
