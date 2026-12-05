"""Unit tests for the QuikDB Node resource scheduler."""

import unittest

from scheduler import NodeResources, QuikDBScheduler, Tier, Workload, WorkloadState
from scheduler.cgroup_adapter import build_cgroup_policy
from scheduler.scenarios import SCENARIOS, run_scenario


class TestQuikDBScheduler(unittest.TestCase):
    def test_critical_db_preempts_batch_build(self) -> None:
        sched = QuikDBScheduler(NodeResources(total_ram_mb=8192, total_cpu_cores=4.0, db_headroom_mb=1024))
        sched.submit(Workload("build", "App Build", Tier.BATCH, ram_mb=6144, min_ram_mb=2048, cpu_cores=2.0, duration_ticks=4, arrival_tick=0))
        sched.submit(Workload("db", "Postgres", Tier.CRITICAL, ram_mb=4096, cpu_cores=2.0, duration_ticks=3, arrival_tick=1))

        snap0 = sched.step()
        self.assertIn("build", snap0.running_ids)

        snap1 = sched.step()
        self.assertIn("db", snap1.running_ids)
        self.assertIn("build", snap1.paused_ids)

    def test_ai_offloads_to_cloud_when_headroom_insufficient(self) -> None:
        sched = QuikDBScheduler(NodeResources(total_ram_mb=16384, total_cpu_cores=8.0, db_headroom_mb=2048))
        sched.submit(Workload("db", "Postgres", Tier.CRITICAL, ram_mb=8192, cpu_cores=2.0, duration_ticks=4))
        sched.submit(Workload("ai", "LLM 14B", Tier.INTERACTIVE, ram_mb=8192, cpu_cores=4.0, duration_ticks=2, allow_cloud_offload=True))

        snap = sched.step()
        self.assertIn("db", snap.running_ids)
        self.assertIn("ai", snap.offloaded_ids)

    def test_anti_starvation_promotes_waiting_batch_build(self) -> None:
        spec = SCENARIOS["starvation-test"]()
        sched, _ = run_scenario(spec)
        build = sched.workloads["ci-build"]
        self.assertEqual(build.state, WorkloadState.COMPLETED)

    def test_priority_inversion_detected_and_mitigated(self) -> None:
        spec = SCENARIOS["priority-inversion"]()
        sched, _ = run_scenario(spec)
        self.assertGreaterEqual(sched.priority_inversions_detected, 1)
        self.assertEqual(sched.workloads["ci-migrate"].state, WorkloadState.COMPLETED)
        self.assertEqual(sched.workloads["db-pg"].state, WorkloadState.COMPLETED)

    def test_oom_spike_protects_database(self) -> None:
        spec = SCENARIOS["oom-spike"]()
        sched, _ = run_scenario(spec)
        self.assertGreaterEqual(sched.oom_protections_triggered, 1)
        self.assertEqual(sched.workloads["db-pg"].state, WorkloadState.COMPLETED)
        self.assertEqual(sched.workloads["ai-rogue"].state, WorkloadState.FAILED)

    def test_cgroup_policy_generation(self) -> None:
        res = NodeResources(total_ram_mb=16384)
        db = Workload("db", "Postgres", Tier.CRITICAL, ram_mb=4096, cpu_cores=2.0, duration_ticks=1)
        policy = build_cgroup_policy(db, res)
        self.assertEqual(policy.cpu_weight, 1000)
        self.assertEqual(policy.memory_min_mb, 4096)
        self.assertEqual(policy.oom_score_adj, -900)


if __name__ == "__main__":
    unittest.main()
