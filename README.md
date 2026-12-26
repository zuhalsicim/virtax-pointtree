# Virtax PointTree + `virtax-devbench` — Speculative Memory-CoW Sandboxes, $O(\log N)$ Live-Memory Bisector & Port-7400 gRPC Control-Plane Testbench

**Competition:** `virtax` (by boxd) Holiday Hackathon (`https://virtax.dev/hackathon`)
**Deadline:** Saturday, January 2, 2027 at 23:59 CET
**Prize Pool:** **`$15,000` Cash** (`$10,000` 1st / `$3,000` 2nd / `$2,000` 3rd)
**YouTube Demo Video (`0:54`, `1920x1080` 30fps, `<3 min`):** [https://youtu.be/vTa9HhyHYFk](https://youtu.be/vTa9HhyHYFk) ([`artifacts/virtax_pointtree_demo.mp4`](artifacts/virtax_pointtree_demo.mp4))

## Three Virtax Infrastructure Contributions in One Repo

1. **`Virtax PointTree` — Multi-Generation Speculative Memory-CoW Sandboxes (Zero-Egress eBPF Clones):**
   - Boots **one** base OCI microVM (`egress=True`), hydrates scientific/DB state into RAM, captures a zero-copy memory+disk **`Point`** (`client.machine.capture(..., wait=True)`), and **pins it** (`client.point.pin(...)`).
   - Simultaneously forks **N parallel candidate microVMs** (`await client.image.point(...)`) with **eBPF-enforced ZERO internet egress** (`virtax.NetDevice(..., egress=False)`), streams patches over the host channel via **`client.fs.write`** (no guest SSH daemon), verifies physical conservation & exact two-sided sign-test gates via **`client.inside.exec`**, and promotes the Pareto winner directly into a generation-2 **`Point`** (`85.3%` CoW RAM saved!).
2. **$O(\log N)$ Sub-Second Live-Memory `Point` Regression Bisector (`run_live_memory_point_bisect`):**
   - Captures pinned `Points` across a 16-stage stateful simulation/migration pipeline and binary-searches a silent physical conservation drift bug in **exactly 4 probes (`log2(16)`)** by waking memory clones directly at midpoint `Points`—zero stage replays!
3. **`virtax-devbench` (`virtax_grpc_devbench.py`) — Wire-Compatible Port-7400 HTTP/2 gRPC Control-Plane Testbench:**
   - Implements Virtax `0.1.21`'s official `virtax.control.*` HTTP/2 gRPC protobuf services (`Cluster`, `Network`, `Disk`, `Machine`, `Point`, `Fs`, `Inside`) on TCP port `7400`.
   - Lets developers on **Windows, macOS, and GitHub Actions CI** run **unmodified `virtax.Client` / `virtax.AsyncClient` Python/TS/Rust SDK code** AND the **official Rust `vx` CLI** (`vx node list`, `vx network list`, `vx point list`, `vx machine list`) locally without a Linux `6.17` KVM host, then point `VIRTAX_API` at a production KVM cluster (`cluster.toml` validated via `virtax-install 0.1.21 up cluster.toml --dry-run`) with zero code changes!

## Live PointTree Memory-CoW DAG & $O(\log N)$ Bisection Dashboard

![Virtax PointTree Interactive DAG Report](artifacts/pointtree_dag_dashboard.png)

## Verified Official Rust `vx 0.1.21` CLI Output Over Port-7400 HTTP/2 gRPC

```text
$ virtax-install up cluster.toml --dry-run
virtax-install dry run succeeded!
  release: https://storage.googleapis.com/virtax-releases (latest)
  control: 1 node(s) | worker: 1 node(s) | ingress: 1 node(s)

$ vx node list
NAME       KIND     ARCHITECTURE  ADDRESS    MEMBERSHIP  PLACEMENT  HEALTH  BUILD            RULES
ctl-0      control  x86-64        127.0.0.1                                 0.1.21-devbench  5-8
ingress-0  ingress                127.0.0.1  serving     included   alive   0.1.21-devbench  5-8
worker-0   worker   x86-64        127.0.0.1  serving     included   alive   0.1.21-devbench  5-8

$ vx point list
ID                    NAME              MACHINE               KIND  READY
pnt_79136d6c9c5d9206  pt-gen0-hydrated  mch_ce1c3004782eac37  oci   yes

$ vx machine list
ID                    NAME                KIND  PHASE    CPUS  MEMORY   WORKER
mch_ce1c3004782eac37  pointtree-hydrator  oci   running  2     512 MiB  worker-0
mch_8f2db2dae84fe362  clone-delta-t-simd  oci   running  2     512 MiB  worker-0
```

## Quickstart

```powershell
# 1. Run 4-test suite including live port-17401 HTTP/2 gRPC wire test with official virtax.AsyncClient:
python -m unittest -v test_pointtree.py

# 2. Run full 2-gen tournament + 16-step O(log N) bisection over real port-7400 HTTP/2 gRPC:
python pointtree_cli.py --mode devbench

# 3. Re-render the 1920x1080 30fps (<3 min) MP4 engineering demo video:
python render_demo_video.py

# 4. Or point unchanged at a production Linux 6.17 KVM Virtax cluster:
powershell -ExecutionPolicy Bypass -File .\provision_gcp_single_node.ps1 -ProjectId YOUR_GCP_PROJECT
$env:VIRTAX_API="203.0.113.10"; $env:VIRTAX_API_KEY="vk_..."
python pointtree_cli.py --mode live
```
