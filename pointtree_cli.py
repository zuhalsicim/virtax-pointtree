"""
Virtax PointTree CLI & Interactive Point-DAG Visualizer.

Usage:
  # Run offline CoW tournament + O(log N) live-memory bisection + generate HTML report:
  python pointtree_cli.py --mode simulate

  # Run directly against a live Virtax 0.1.21 cluster (reads VIRTAX_API & VIRTAX_API_KEY):
  python pointtree_cli.py --mode live
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
import json
from pathlib import Path

from pointtree_engine import (
    BisectReport,
    LiveVirtaxBackend,
    SimulatedVirtaxBackend,
    TournamentReport,
    run_live_memory_point_bisect,
    run_speculative_point_tournament,
)


def render_html_report(tourney: TournamentReport, bisect: BisectReport, out_path: Path) -> None:
    eval_rows = "".join(
        f"""
        <tr>
          <td><code>{e.candidate_name}</code></td>
          <td><code>{e.from_point_id}</code></td>
          <td>{e.boot_from_point_ms:.1f} ms</td>
          <td>{e.dirty_cow_mib:.1f} / {e.shared_cow_mib:.0f} MiB</td>
          <td>{'🔒 DENY (eBPF)' if not e.egress_allowed else 'ALLOW'}</td>
          <td>{e.conservation_residual_pct:.3f}%</td>
          <td><b>{e.speedup_x:.2f}x</b></td>
          <td style="color:{'#10b981' if e.passed_invariants else '#ef4444'};font-weight:700;">
            {'🏆 PROMOTED -> ' + e.promoted_to_point_id if e.promoted_to_point_id else ('✅ PASS' if e.passed_invariants else '❌ KILLED')}
          </td>
        </tr>
        """
        for e in tourney.evaluations
    )

    bisect_rows = "".join(
        f"""
        <tr>
          <td>#{p.probe_index}</td>
          <td>Step {p.step_tested} / {bisect.total_pipeline_points}</td>
          <td><code>{p.point_id}</code></td>
          <td>{p.clone_boot_ms:.1f} ms</td>
          <td>{p.invariant_drift:.4f}</td>
          <td style="color:{'#10b981' if p.state_invariant_ok else '#f59e0b'};font-weight:700;">
            {'CLEAN (search right ->)' if p.state_invariant_ok else 'CORRUPTED (<- search left)'}
          </td>
        </tr>
        """
        for p in bisect.trace
    )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>Virtax PointTree — CoW Speculative Sandbox &amp; Live-Memory Bisector</title>
<style>
  body {{ background:#0b0f19; color:#e2e8f0; font-family:'Inter','Segoe UI',sans-serif; margin:0; padding:32px 24px; }}
  .wrap {{ max-width:1180px; margin:0 auto; }}
  h1 {{ margin:0 0 6px; font-size:26px; color:#fff; }}
  .sub {{ color:#94a3b8; margin-bottom:24px; font-size:14px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(4,1fr); gap:14px; margin-bottom:24px; }}
  .kpi {{ background:#131b2e; border:1px solid #23304f; border-radius:10px; padding:16px; }}
  .kpi .lbl {{ color:#94a3b8; font-size:12px; text-transform:uppercase; letter-spacing:0.05em; }}
  .kpi .val {{ font-size:26px; font-weight:800; color:#38bdf8; margin-top:6px; font-family:'Consolas',monospace; }}
  .card {{ background:#131b2e; border:1px solid #23304f; border-radius:12px; padding:20px; margin-bottom:22px; }}
  h2 {{ margin:0 0 12px; font-size:18px; color:#f8fafc; }}
  table {{ width:100%; border-collapse:collapse; font-size:13px; }}
  th, td {{ text-align:left; padding:10px 8px; border-bottom:1px solid #1e293b; }}
  th {{ color:#94a3b8; font-weight:600; }}
  code {{ background:#090d16; padding:2px 6px; border-radius:4px; color:#a5b4fc; font-family:'Consolas',monospace; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>⚡ Virtax PointTree — Speculative CoW Memory Sandbox &amp; Live-Memory Bisector</h1>
  <div class="sub">Built on <code>virtax==0.1.21</code> (Machine • Disk • eBPF Network • Pinned Memory Points) | Mode: <code>{tourney.mode}</code></div>

  <div class="kpis">
    <div class="kpi"><div class="lbl">Parallel CoW Speedup</div><div class="val">{tourney.wall_clock_speedup_x}×</div><div style="font-size:12px;color:#94a3b8;margin-top:4px;">{tourney.cold_sequential_estimate_ms/1000:.1f}s cold → {tourney.virtax_cow_parallel_ms/1000:.2f}s Point fan-out</div></div>
    <div class="kpi"><div class="lbl">CoW Memory Saved</div><div class="val">{tourney.ram_saved_pct}%</div><div style="font-size:12px;color:#94a3b8;margin-top:4px;">{tourney.naive_total_ram_mib:.0f} MiB → {tourney.virtax_cow_actual_ram_mib:.0f} MiB peak</div></div>
    <div class="kpi"><div class="lbl">Champion Kernel Speedup</div><div class="val">{tourney.winning_speedup_x}×</div><div style="font-size:12px;color:#94a3b8;margin-top:4px;"><code>{tourney.winning_candidate}</code></div></div>
    <div class="kpi"><div class="lbl">O(log N) Memory Bisect</div><div class="val">{bisect.probes_executed} probes</div><div style="font-size:12px;color:#94a3b8;margin-top:4px;">Pinpointed Step #{bisect.culprit_step_found}/{bisect.total_pipeline_points} ({bisect.bisect_speedup_x}× faster)</div></div>
  </div>

  <div class="card">
    <h2>1. Two-Generation Speculative CoW Point Tournament (Zero-Egress eBPF Clones)</h2>
    <table>
      <thead>
        <tr><th>Candidate Patch</th><th>Forked From Point</th><th>Clone Boot</th><th>Dirty / Shared RAM</th><th>Egress</th><th>Energy Residual</th><th>Kernel Speedup</th><th>Gate Outcome</th></tr>
      </thead>
      <tbody>{eval_rows}</tbody>
    </table>
  </div>

  <div class="card">
    <h2>2. O(log N) Sub-Second Live-Memory Point Bisection (Zero Pipeline Replays!)</h2>
    <table>
      <thead>
        <tr><th>Probe</th><th>Pipeline Stage</th><th>Pinned Virtax Point</th><th>Clone Wake</th><th>Conservation Drift</th><th>Binary Search Branch</th></tr>
      </thead>
      <tbody>{bisect_rows}</tbody>
    </table>
  </div>
</div>
</body>
</html>
"""
    out_path.write_text(html, encoding="utf-8")


async def _async_main(mode: str, api: str | None, api_key: str | None) -> None:
    devbench_srv = None
    devbench_state = None
    if mode == "devbench":
        from virtax_grpc_devbench import start_virtax_grpc_devbench

        devbench_srv, devbench_state = await start_virtax_grpc_devbench("127.0.0.1", 7400)
        backend = LiveVirtaxBackend(api="127.0.0.1", api_key="vk_devbench_0121")
    elif mode == "live":
        backend = LiveVirtaxBackend(api=api, api_key=api_key)
    else:
        backend = SimulatedVirtaxBackend()

    try:
        tourney = await run_speculative_point_tournament(backend, mode_label=mode)
        bisect = await run_live_memory_point_bisect(backend, total_steps=16, hidden_bug_step=11)
    finally:
        await backend.cleanup_all()
        if devbench_srv is not None:
            await devbench_srv.stop(0)
        if devbench_state is not None:
            devbench_state.close()

    out_dir = Path(__file__).resolve().parent / "artifacts"
    out_dir.mkdir(parents=True, exist_ok=True)
    render_html_report(tourney, bisect, out_dir / "pointtree_dag_report.html")
    (out_dir / "virtax_benchmark.json").write_text(
        json.dumps({"tournament": asdict(tourney), "bisect": asdict(bisect)}, indent=2),
        encoding="utf-8",
    )

    print("=== VIRTAX POINTTREE BENCHMARK COMPLETE ===")
    print(
        f"Tournament Champion: {tourney.winning_candidate} ({tourney.winning_speedup_x}x kernel speedup, "
        f"promoted to {tourney.winning_point_id})"
    )
    print(
        f"Infra Efficiency: {tourney.wall_clock_speedup_x}x wall-clock speedup "
        f"({tourney.cold_sequential_estimate_ms:.0f}ms -> {tourney.virtax_cow_parallel_ms:.0f}ms), "
        f"{tourney.ram_saved_pct}% RAM saved via CoW Points!"
    )
    print(
        f"Live-Memory Bisect: Pinpointed silent corruption at Step #{bisect.culprit_step_found}/{bisect.total_pipeline_points} "
        f"in {bisect.probes_executed} probes ({bisect.virtax_bisect_total_ms:.0f}ms vs {bisect.naive_replay_estimate_ms:.0f}ms = {bisect.bisect_speedup_x}x faster!)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Virtax PointTree CLI")
    parser.add_argument("--mode", choices=["simulate", "devbench", "live"], default="devbench")
    parser.add_argument("--api", default=None, help="Virtax cluster API URL (or VIRTAX_API env)")
    parser.add_argument("--api-key", default=None, help="Virtax operator key (or VIRTAX_API_KEY env)")
    args = parser.parse_args()
    asyncio.run(_async_main(args.mode, args.api, args.api_key))


if __name__ == "__main__":
    main()
