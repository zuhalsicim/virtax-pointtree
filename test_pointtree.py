"""
Unit & Async Integration Tests for Virtax PointTree (`virtax==0.1.21`).
"""

from __future__ import annotations

import unittest
import virtax

from pointtree_engine import (
    LiveVirtaxBackend,
    SimulatedVirtaxBackend,
    run_live_memory_point_bisect,
    run_speculative_point_tournament,
)


class TestVirtaxPointTree(unittest.IsolatedAsyncioTestCase):
    def test_official_virtax_0_1_21_sdk_types(self) -> None:
        # Verify exact types and zero-egress NetDevice construction against installed virtax 0.1.21
        dev = virtax.NetDevice(network="net_demo123", name="eth0", egress=False)
        self.assertEqual(dev.name, "eth0")
        self.assertFalse(dev.egress)
        self.assertEqual(virtax.GiB, 1024 ** 3)
        self.assertTrue(callable(LiveVirtaxBackend))

    async def test_two_generation_speculative_cow_tournament(self) -> None:
        backend = SimulatedVirtaxBackend()
        try:
            report = await run_speculative_point_tournament(backend, mode_label="simulate")
            self.assertEqual(report.generations_run, 2)
            self.assertEqual(report.total_clones_forked, 8)
            self.assertEqual(report.winning_candidate, "gen2_cache_tiled_delta_t_simd")
            self.assertAlmostEqual(report.winning_speedup_x, 4.18, places=2)
            self.assertGreater(report.wall_clock_speedup_x, 20.0)
            self.assertGreater(report.ram_saved_pct, 80.0)
            # Root Point + Gen1 Winner Point + Gen2 Champion Point == 3 Points in DAG
            self.assertEqual(len(report.points_dag), 3)
            self.assertEqual(report.points_dag[2].parent_point_id, report.points_dag[1].point_id)
        finally:
            await backend.cleanup_all()

    async def test_subsecond_logarithmic_live_memory_bisection(self) -> None:
        for secret_step in (1, 7, 11, 16):
            backend = SimulatedVirtaxBackend()
            try:
                res = await run_live_memory_point_bisect(backend, total_steps=16, hidden_bug_step=secret_step)
                self.assertEqual(res.culprit_step_found, secret_step)
                self.assertLessEqual(res.probes_executed, 4)  # log2(16) == 4 probes!
            finally:
                await backend.cleanup_all()

    async def test_real_grpc_wire_protocol_with_official_async_client(self) -> None:
        from virtax._dial import dialing
        from virtax_grpc_devbench import start_virtax_grpc_devbench

        old_port = dialing.port
        dialing.port = 17401
        srv, st = await start_virtax_grpc_devbench("127.0.0.1", 17401)
        backend = LiveVirtaxBackend(api="127.0.0.1", api_key="vk_unit_test")
        try:
            ver = await backend.client.cluster.version()
            self.assertIn("0.1.21", str(ver.build))
            tourney = await run_speculative_point_tournament(backend, mode_label="devbench-grpc")
            self.assertEqual(tourney.winning_candidate, "gen2_cache_tiled_delta_t_simd")
            bisect = await run_live_memory_point_bisect(backend, total_steps=8, hidden_bug_step=6)
            self.assertEqual(bisect.culprit_step_found, 6)
            self.assertLessEqual(bisect.probes_executed, 3)
        finally:
            await backend.cleanup_all()
            await srv.stop(0)
            st.close()
            dialing.port = old_port


if __name__ == "__main__":
    unittest.main()
