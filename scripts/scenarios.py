#!/usr/bin/env python3
"""YatComNet 扩展场景实验: 去重增量、容错恢复、私有安全隔离与 Kubo 融合对比."""

import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import time

# 复用主基准脚本中的 NetEm 拓扑与基础工具.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from benchmark import Topology, digest, run  # noqa: E402


class _BaseArgs:
    """提供 Topology 所需的最小参数接口."""

    def __init__(self, netem: bool, rate_mbit: int, slow_mbit: int, loss_pct: float):
        self.netem = netem
        self.rate_mbit = rate_mbit
        self.slow_mbit = slow_mbit
        self.loss_pct = loss_pct


class ProcGroup:
    """统一管理场景子进程生命周期."""

    def __init__(self, log_handle):
        self.log = log_handle
        self.procs: list[subprocess.Popen] = []

    def start(self, *cmd, stdout=subprocess.PIPE, stderr=None, env=None):
        p = subprocess.Popen(
            cmd,
            stdout=stdout,
            stderr=self.log if stderr is None else stderr,
            text=True,
            env=env,
        )
        self.procs.append(p)
        return p

    def stop_one(self, proc: subprocess.Popen, force: bool = False):
        if proc.poll() is None:
            if force:
                proc.kill()
            else:
                proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    def stop_all(self):
        for p in reversed(self.procs):
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
            if p.stdout:
                p.stdout.close()
        self.procs.clear()


def read_json_line(proc: subprocess.Popen, timeout: float) -> dict:
    with selectors.DefaultSelector() as sel:
        sel.register(proc.stdout, selectors.EVENT_READ)
        if not sel.select(timeout):
            raise TimeoutError(f"等待进程就绪超时: {proc.args}")
        line = proc.stdout.readline()
    if not line:
        raise RuntimeError(f"进程提前退出 (code={proc.poll()}): {proc.args}")
    return json.loads(line)


def bounded_run(cmd, log_handle, timeout: float, env=None) -> str:
    return subprocess.run(
        cmd, check=True, text=True, stderr=log_handle,
        stdout=subprocess.PIPE, timeout=timeout, env=env,
    ).stdout


def wait_http_ready(topo: Topology, url: str, proc: subprocess.Popen, timeout: float = 15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"HTTP 服务提前退出: {proc.returncode}")
        probe = subprocess.run(
            topo.cmd(2, "curl", "-fsSI", "--noproxy", "*", "--max-time", "2", url),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=4,
        )
        if probe.returncode == 0:
            return
        time.sleep(0.1)
    raise TimeoutError("HTTP 服务不可用")


def setup_pki(topo: Topology, binary: Path, work: Path, count: int, log_handle, timeout: float):
    auth = work / "authority"
    bounded_run(topo.cmd(0, str(binary), "network", "init", "-authority", str(auth)), log_handle, timeout)
    for i in range(count + 2):
        bounded_run(
            topo.cmd(
                0, str(binary), "network", "issue", "-authority", str(auth),
                "-name", "tracker" if i == 0 else f"node-{i}",
                "-hosts", topo.host(i), "-out", str(work / f"id-{i}"),
            ),
            log_handle, timeout,
        )
    return auth


def start_tracker(topo: Topology, pg: ProcGroup, binary: Path, work: Path, port: int, timeout: float) -> str:
    tracker_url = f"https://{topo.host(0)}:{port}"
    proc = pg.start(*topo.cmd(
        0, str(binary), "tracker", "-identity", str(work / "id-0"),
        "-listen", f"{topo.host(0)}:{port}", "-data", str(work / "tracker"),
    ))
    read_json_line(proc, timeout)
    return tracker_url


def write_random_pieces(path: Path, n_pieces: int, piece_size: int, seed: int) -> list[bytes]:
    rng = random.Random(seed)
    pieces = [rng.randbytes(piece_size) for _ in range(n_pieces)]
    with path.open("wb") as f:
        for blk in pieces:
            f.write(blk)
    return pieces


def write_pieces(path: Path, pieces: list[bytes]):
    with path.open("wb") as f:
        for blk in pieces:
            f.write(blk)


def get_source_uploaded(topo: Topology, binary: Path, work: Path, tracker: str, task_id: str, log_handle, timeout: float) -> int:
    out = bounded_run(
        topo.cmd(0, str(binary), "status", "-identity", str(work / "id-0"), "-tracker", tracker, "-id", task_id),
        log_handle, timeout,
    )
    status = json.loads(out)
    for p in status["peers"]:
        if p["name"] == "node-1":
            return int(p["uploaded_bytes"])
    return 0


# ---------------------------------------------------------------------------
# E6: 内容寻址去重与增量同步 (dedup)
# ---------------------------------------------------------------------------

def run_dedup_suite(args, out: Path, log_handle):
    records = []
    piece_size = args.piece_size
    n_pieces = (args.size_mib << 20) // piece_size
    size_bytes = n_pieces * piece_size

    # E6a: 跨版本增量同步 (v1 预置缓存 -> 分发变更比例 mutation_pct 的 v2).
    mutation_list = [int(x) for x in args.mutation_pcts.split(",")]
    for mut_pct in mutation_list:
        for rep in range(1, args.repeat + 1):
            for mode in ("http", "adaptive"):
                print(f"[dedup-incremental] mut={mut_pct}% mode={mode} nodes={args.nodes} rep={rep}", flush=True)
                with tempfile.TemporaryDirectory(prefix="ycn-dedup-") as tmp:
                    work = Path(tmp)
                    v1_pieces = write_random_pieces(work / "v1.bin", n_pieces, piece_size, args.seed + rep)
                    rng = random.Random(args.seed + rep * 997 + mut_pct)
                    n_mut = round(n_pieces * mut_pct / 100.0)
                    mut_indices = set(rng.sample(range(n_pieces), n_mut)) if n_mut > 0 else set()
                    v2_pieces = [
                        rng.randbytes(piece_size) if idx in mut_indices else blk
                        for idx, blk in enumerate(v1_pieces)
                    ]
                    v2_path = work / "v2.bin"
                    write_pieces(v2_path, v2_pieces)
                    expected_v2 = digest(v2_path)

                    topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), args.nodes, args.rtt_ms)
                    pg = ProcGroup(log_handle)
                    try:
                        topo.setup()
                        if mode == "http":
                            url = f"http://{topo.host(1)}:{args.port}/{v2_path.name}"
                            srv = pg.start(
                                *topo.cmd(1, "python3", "-m", "http.server", str(args.port), "--bind", topo.host(1), "--directory", str(work)),
                                stdout=subprocess.DEVNULL,
                            )
                            wait_http_ready(topo, url, srv)
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = [
                                pg.start(*topo.cmd(
                                    i, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                    "-o", str(work / f"out-{i}"), url,
                                ))
                                for i in range(2, args.nodes + 2)
                            ]
                            def _wait_http(p):
                                p.communicate(timeout=args.timeout + 4)
                                if p.returncode != 0:
                                    raise RuntimeError(f"curl failed: {p.returncode}")
                                return time.monotonic() - t0
                            with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                                times = list(ex.map(_wait_http, procs))
                            tx1 = topo.tx()
                            for i in range(2, args.nodes + 2):
                                if digest(work / f"out-{i}") != expected_v2:
                                    raise RuntimeError("HTTP v2 SHA-256 mismatch")
                            rec = {
                                "experiment": "dedup_incremental", "mode": mode, "mutation_pct": mut_pct,
                                "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep,
                                "size_bytes": size_bytes, "piece_size": piece_size,
                                "makespan_seconds": round(max(times), 6),
                                "source_payload_bytes": size_bytes * args.nodes,
                                "source_payload_fraction": 1.0,
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "total_cached_bytes": 0,
                                "total_downloaded_bytes": size_bytes * args.nodes,
                                "total_deduplicated_bytes": 0,
                                "traffic_saved_pct": 0.0,
                            }
                        else:
                            setup_pki(topo, args.binary, work, args.nodes, log_handle, args.timeout)
                            tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                            # 预置各接收端本地内容寻址缓存 (模拟此前已同步 v1 数据集).
                            v1_pub = pg.start(*topo.cmd(
                                1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                                "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                                "-store", str(work / "origin-cache"), "-file", str(work / "v1.bin"),
                                "-piece-size", str(piece_size),
                            ))
                            read_json_line(v1_pub, args.timeout)
                            pg.stop_one(v1_pub)
                            for i in range(2, args.nodes + 2):
                                shutil.copytree(work / "origin-cache", work / f"cache-{i}")

                            # 正式发布 v2 并在 NetEm 下执行增量分发计时.
                            v2_pub = pg.start(*topo.cmd(
                                1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                                "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                                "-store", str(work / "origin-cache"), "-file", str(v2_path),
                                "-piece-size", str(piece_size),
                            ))
                            pub_info = read_json_line(v2_pub, args.timeout)
                            task_id = pub_info["id"]
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = [
                                pg.start(*topo.cmd(
                                    i, str(args.binary), "fetch", "-identity", str(work / f"id-{i}"),
                                    "-tracker", tracker, "-id", task_id, "-host", topo.host(i),
                                    "-listen", f"{topo.host(i)}:0", "-store", str(work / f"cache-{i}"),
                                    "-out", str(work / f"out-{i}"), "-mode", "adaptive",
                                    "-peers", "8", "-pipeline", "256", "-max-batch", "16",
                                    "-timeout", f"{args.timeout}s", "-keep-seeding",
                                ))
                                for i in range(2, args.nodes + 2)
                            ]
                            def _wait_p2p(p):
                                info = read_json_line(p, args.timeout)
                                return time.monotonic() - t0, info
                            with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                                results = list(ex.map(_wait_p2p, procs))
                            tx1 = topo.tx()
                            time.sleep(1.5)
                            src_bytes = get_source_uploaded(topo, args.binary, work, tracker, task_id, log_handle, args.timeout)
                            for i in range(2, args.nodes + 2):
                                if digest(work / f"out-{i}") != expected_v2:
                                    raise RuntimeError("YatComNet v2 SHA-256 mismatch")
                            times = [t for t, _ in results]
                            cached = sum(r["transfer"]["cached_bytes"] for _, r in results)
                            downloaded = sum(r["transfer"]["downloaded_bytes"] for _, r in results)
                            deduped = sum(r["transfer"]["deduplicated_bytes"] for _, r in results)
                            total_need = size_bytes * args.nodes
                            rec = {
                                "experiment": "dedup_incremental", "mode": mode, "mutation_pct": mut_pct,
                                "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep,
                                "size_bytes": size_bytes, "piece_size": piece_size,
                                "makespan_seconds": round(max(times), 6),
                                "source_payload_bytes": src_bytes,
                                "source_payload_fraction": round(src_bytes / total_need, 6),
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "total_cached_bytes": cached,
                                "total_downloaded_bytes": downloaded,
                                "total_deduplicated_bytes": deduped,
                                "traffic_saved_pct": round((1.0 - downloaded / total_need) * 100.0, 3),
                            }
                        records.append(rec)
                    finally:
                        pg.stop_all()
                        topo.close()

    # E6b: 文件内冗余块去重 (稀疏科研矩阵 / 重复块数据集).
    dup_list = [int(x) for x in args.dup_pcts.split(",")]
    for dup_pct in dup_list:
        for rep in range(1, args.repeat + 1):
            for mode in ("http", "adaptive"):
                print(f"[dedup-intrafile] dup={dup_pct}% mode={mode} nodes={args.nodes} rep={rep}", flush=True)
                with tempfile.TemporaryDirectory(prefix="ycn-intra-") as tmp:
                    work = Path(tmp)
                    rng = random.Random(args.seed + rep * 313 + dup_pct)
                    n_unique = max(1, round(n_pieces * (100 - dup_pct) / 100.0))
                    base_blocks = [rng.randbytes(piece_size) for _ in range(n_unique)]
                    zero_block = b"\x00" * piece_size
                    pieces = base_blocks + [zero_block] * (n_pieces - n_unique)
                    rng.shuffle(pieces)
                    ds_path = work / "sparse.bin"
                    write_pieces(ds_path, pieces)
                    expected = digest(ds_path)

                    topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), args.nodes, args.rtt_ms)
                    pg = ProcGroup(log_handle)
                    try:
                        topo.setup()
                        if mode == "http":
                            url = f"http://{topo.host(1)}:{args.port}/{ds_path.name}"
                            srv = pg.start(
                                *topo.cmd(1, "python3", "-m", "http.server", str(args.port), "--bind", topo.host(1), "--directory", str(work)),
                                stdout=subprocess.DEVNULL,
                            )
                            wait_http_ready(topo, url, srv)
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = [
                                pg.start(*topo.cmd(
                                    i, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                    "-o", str(work / f"out-{i}"), url,
                                ))
                                for i in range(2, args.nodes + 2)
                            ]
                            def _wait_http(p):
                                p.communicate(timeout=args.timeout + 4)
                                if p.returncode != 0:
                                    raise RuntimeError(f"curl failed: {p.returncode}")
                                return time.monotonic() - t0
                            with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                                times = list(ex.map(_wait_http, procs))
                            tx1 = topo.tx()
                            for i in range(2, args.nodes + 2):
                                if digest(work / f"out-{i}") != expected:
                                    raise RuntimeError("HTTP sparse SHA-256 mismatch")
                            rec = {
                                "experiment": "dedup_intrafile", "mode": mode, "mutation_pct": dup_pct,
                                "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep,
                                "size_bytes": size_bytes, "piece_size": piece_size,
                                "makespan_seconds": round(max(times), 6),
                                "source_payload_bytes": size_bytes * args.nodes,
                                "source_payload_fraction": 1.0,
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "total_cached_bytes": 0,
                                "total_downloaded_bytes": size_bytes * args.nodes,
                                "total_deduplicated_bytes": 0,
                                "traffic_saved_pct": 0.0,
                            }
                        else:
                            setup_pki(topo, args.binary, work, args.nodes, log_handle, args.timeout)
                            tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                            pub = pg.start(*topo.cmd(
                                1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                                "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                                "-store", str(work / "origin-cache"), "-file", str(ds_path),
                                "-piece-size", str(piece_size),
                            ))
                            task_id = read_json_line(pub, args.timeout)["id"]
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = [
                                pg.start(*topo.cmd(
                                    i, str(args.binary), "fetch", "-identity", str(work / f"id-{i}"),
                                    "-tracker", tracker, "-id", task_id, "-host", topo.host(i),
                                    "-listen", f"{topo.host(i)}:0", "-store", str(work / f"cache-{i}"),
                                    "-out", str(work / f"out-{i}"), "-mode", "adaptive",
                                    "-peers", "8", "-pipeline", "256", "-max-batch", "16",
                                    "-timeout", f"{args.timeout}s", "-keep-seeding",
                                ))
                                for i in range(2, args.nodes + 2)
                            ]
                            def _wait_p2p(p):
                                info = read_json_line(p, args.timeout)
                                return time.monotonic() - t0, info
                            with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                                results = list(ex.map(_wait_p2p, procs))
                            tx1 = topo.tx()
                            time.sleep(1.5)
                            src_bytes = get_source_uploaded(topo, args.binary, work, tracker, task_id, log_handle, args.timeout)
                            for i in range(2, args.nodes + 2):
                                if digest(work / f"out-{i}") != expected:
                                    raise RuntimeError("YatComNet sparse SHA-256 mismatch")
                            times = [t for t, _ in results]
                            cached = sum(r["transfer"]["cached_bytes"] for _, r in results)
                            downloaded = sum(r["transfer"]["downloaded_bytes"] for _, r in results)
                            deduped = sum(r["transfer"]["deduplicated_bytes"] for _, r in results)
                            total_need = size_bytes * args.nodes
                            rec = {
                                "experiment": "dedup_intrafile", "mode": mode, "mutation_pct": dup_pct,
                                "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep,
                                "size_bytes": size_bytes, "piece_size": piece_size,
                                "makespan_seconds": round(max(times), 6),
                                "source_payload_bytes": src_bytes,
                                "source_payload_fraction": round(src_bytes / total_need, 6),
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "total_cached_bytes": cached,
                                "total_downloaded_bytes": downloaded,
                                "total_deduplicated_bytes": deduped,
                                "traffic_saved_pct": round((1.0 - downloaded / total_need) * 100.0, 3),
                            }
                        records.append(rec)
                    finally:
                        pg.stop_all()
                        topo.close()

    _export_records(out, records)


# ---------------------------------------------------------------------------
# E7: 容错与异常恢复 (fault)
# ---------------------------------------------------------------------------

def run_fault_suite(args, out: Path, log_handle):
    records = []
    piece_size = args.piece_size
    n_pieces = (args.size_mib << 20) // piece_size
    size_bytes = n_pieces * piece_size

    # E7a: 源端中途强制下线 (Origin Kill).
    # YatComNet 在全群已覆盖所有分块 (或达到阈值) 后立刻 SIGKILL 源端; HTTP 在同一时刻 SIGKILL 服务端.
    for rep in range(1, args.repeat + 1):
        kill_after_s = None
        for mode in ("adaptive", "http"):
            print(f"[fault-origin-kill] mode={mode} nodes={args.nodes} rep={rep}", flush=True)
            with tempfile.TemporaryDirectory(prefix="ycn-fault-ok-") as tmp:
                work = Path(tmp)
                ds_path = work / "dataset.bin"
                write_random_pieces(ds_path, n_pieces, piece_size, args.seed + rep)
                expected = digest(ds_path)
                topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), args.nodes, args.rtt_ms)
                pg = ProcGroup(log_handle)
                try:
                    topo.setup()
                    if mode == "adaptive":
                        setup_pki(topo, args.binary, work, args.nodes, log_handle, args.timeout)
                        tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                        pub = pg.start(*topo.cmd(
                            1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                            "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                            "-store", str(work / "origin-cache"), "-file", str(ds_path),
                            "-piece-size", str(piece_size),
                        ))
                        task_id = read_json_line(pub, args.timeout)["id"]
                        t0 = time.monotonic()
                        procs = [
                            pg.start(*topo.cmd(
                                i, str(args.binary), "fetch", "-identity", str(work / f"id-{i}"),
                                "-tracker", tracker, "-id", task_id, "-host", topo.host(i),
                                "-listen", f"{topo.host(i)}:0", "-store", str(work / f"cache-{i}"),
                                "-out", str(work / f"out-{i}"), "-mode", "adaptive",
                                "-peers", "8", "-pipeline", "256", "-max-batch", "16",
                                "-timeout", f"{args.timeout}s", "-keep-seeding",
                            ))
                            for i in range(2, args.nodes + 2)
                        ]
                        # 监控所有接收端本地缓存并集: 一旦接收端集群已完整覆盖 100% 分块即立刻 SIGKILL 源端!
                        # 这样确保此时无任何单个接收端已下完 (仍在下载中), 却考验群内协同接管能力.
                        origin_hashes = set()
                        for sub in (work / "origin-cache").rglob("*"):
                            if sub.is_file():
                                origin_hashes.add(sub.name)
                        killed_at = None
                        origin_up_at_kill = 0
                        max_peer_have_at_kill = 0
                        while time.monotonic() - t0 < args.timeout:
                            union_hashes = set()
                            max_peer_have = 0
                            for i in range(2, args.nodes + 2):
                                cdir = work / f"cache-{i}"
                                if cdir.exists():
                                    local_h = {f.name for f in cdir.rglob("*") if f.is_file() and not f.name.startswith(".")}
                                    union_hashes |= local_h
                                    max_peer_have = max(max_peer_have, len(local_h))
                            if len(union_hashes & origin_hashes) >= len(origin_hashes):
                                killed_at = time.monotonic() - t0
                                max_peer_have_at_kill = max_peer_have
                                try:
                                    origin_up_at_kill = get_source_uploaded(topo, args.binary, work, tracker, task_id, log_handle, 5)
                                except Exception:
                                    origin_up_at_kill = 0
                                pg.stop_one(pub, force=True)
                                break
                            time.sleep(0.1)
                        kill_after_s = killed_at or 5.0
                        def _collect_p2p(item):
                            idx, p = item
                            try:
                                info = read_json_line(p, args.timeout)
                                ok = (work / f"out-{idx}").exists() and digest(work / f"out-{idx}") == expected
                                return ok, time.monotonic() - t0, info
                            except Exception:
                                return False, None, None
                        with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                            res = list(ex.map(_collect_p2p, enumerate(procs, start=2)))
                        ok_count = sum(1 for ok, _, _ in res if ok)
                        ok_times = [t for ok, t, _ in res if ok and t is not None]
                        rec = {
                            "experiment": "fault_origin_kill", "mode": mode, "param": round(kill_after_s, 3),
                            "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep, "size_bytes": size_bytes,
                            "kill_time_seconds": round(kill_after_s, 3),
                            "origin_uploaded_ratio_at_kill": round(origin_up_at_kill / size_bytes, 3),
                            "max_peer_pct_at_kill": round(max_peer_have_at_kill * 100.0 / max(1, len(origin_hashes)), 1),
                            "completed_receivers": ok_count, "total_receivers": args.nodes,
                            "survival_rate": round(ok_count / args.nodes, 4),
                            "makespan_seconds": round(max(ok_times), 6) if ok_times else None,
                            "cached_bytes": 0, "downloaded_bytes": size_bytes * ok_count,
                        }
                    else:
                        url = f"http://{topo.host(1)}:{args.port}/{ds_path.name}"
                        srv = pg.start(
                            *topo.cmd(1, "python3", "-m", "http.server", str(args.port), "--bind", topo.host(1), "--directory", str(work)),
                            stdout=subprocess.DEVNULL,
                        )
                        wait_http_ready(topo, url, srv)
                        t0 = time.monotonic()
                        procs = [
                            pg.start(*topo.cmd(
                                i, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                "-o", str(work / f"out-{i}"), url,
                            ))
                            for i in range(2, args.nodes + 2)
                        ]
                        time.sleep(kill_after_s or 5.0)
                        pg.stop_one(srv, force=True)
                        def _collect_http(item):
                            idx, p = item
                            try:
                                p.communicate(timeout=20)
                            except subprocess.TimeoutExpired:
                                p.kill()
                                p.wait()
                            out_p = work / f"out-{idx}"
                            ok = p.returncode == 0 and out_p.exists() and digest(out_p) == expected
                            return ok, time.monotonic() - t0 if ok else None
                        with concurrent.futures.ThreadPoolExecutor(max_workers=args.nodes) as ex:
                            res = list(ex.map(_collect_http, enumerate(procs, start=2)))
                        ok_count = sum(1 for ok, _ in res if ok)
                        ok_times = [t for ok, t in res if ok and t is not None]
                        rec = {
                            "experiment": "fault_origin_kill", "mode": mode, "param": round(kill_after_s or 5.0, 3),
                            "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep, "size_bytes": size_bytes,
                            "kill_time_seconds": round(kill_after_s or 5.0, 3),
                            "origin_uploaded_ratio_at_kill": None,
                            "max_peer_pct_at_kill": None,
                            "completed_receivers": ok_count, "total_receivers": args.nodes,
                            "survival_rate": round(ok_count / args.nodes, 4),
                            "makespan_seconds": round(max(ok_times), 6) if ok_times else None,
                            "cached_bytes": 0, "downloaded_bytes": size_bytes * ok_count,
                        }
                    records.append(rec)
                finally:
                    pg.stop_all()
                    topo.close()

    # E7b: 接收端断点续传 (Interrupt & Resume at 25%, 50%, 75%).
    for pct in (25, 50, 75):
        for rep in range(1, args.repeat + 1):
            for mode in ("adaptive", "http"):
                print(f"[fault-resume] pct={pct}% mode={mode} rep={rep}", flush=True)
                with tempfile.TemporaryDirectory(prefix="ycn-resume-") as tmp:
                    work = Path(tmp)
                    ds_path = work / "dataset.bin"
                    write_random_pieces(ds_path, n_pieces, piece_size, args.seed + rep)
                    expected = digest(ds_path)
                    # 使用 1 个限速为 slow_mbit 的接收端 + 源端, 便于精确观察不同中断点.
                    topo = Topology(_BaseArgs(args.netem, args.slow_mbit, args.slow_mbit, args.loss_pct), 1, args.rtt_ms)
                    pg = ProcGroup(log_handle)
                    try:
                        topo.setup()
                        target_pieces = max(1, round(n_pieces * pct / 100.0))
                        target_bytes = round(size_bytes * pct / 100.0)
                        if mode == "adaptive":
                            setup_pki(topo, args.binary, work, 1, log_handle, args.timeout)
                            tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                            pub = pg.start(*topo.cmd(
                                1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                                "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                                "-store", str(work / "origin-cache"), "-file", str(ds_path),
                                "-piece-size", str(piece_size),
                            ))
                            task_id = read_json_line(pub, args.timeout)["id"]
                            cache_dir = work / "cache-2"
                            t0 = time.monotonic()
                            p1 = pg.start(*topo.cmd(
                                2, str(args.binary), "fetch", "-identity", str(work / "id-2"),
                                "-tracker", tracker, "-id", task_id, "-host", topo.host(2),
                                "-listen", f"{topo.host(2)}:0", "-store", str(cache_dir),
                                "-out", str(work / "out-2"), "-mode", "adaptive",
                                "-peers", "4", "-pipeline", "256", "-max-batch", "4",
                                "-timeout", f"{args.timeout}s",
                            ))
                            while p1.poll() is None and time.monotonic() - t0 < args.timeout:
                                count = sum(1 for f in cache_dir.rglob("*") if f.is_file() and not f.name.startswith(".")) if cache_dir.exists() else 0
                                if count >= target_pieces:
                                    pg.stop_one(p1, force=True)
                                    break
                                time.sleep(0.05)
                            pre_s = time.monotonic() - t0
                            if (work / "out-2").exists():
                                (work / "out-2").unlink()
                            # 从同一 -store 断点续传.
                            t1 = time.monotonic()
                            p2 = pg.start(*topo.cmd(
                                2, str(args.binary), "fetch", "-identity", str(work / "id-2"),
                                "-tracker", tracker, "-id", task_id, "-host", topo.host(2),
                                "-listen", f"{topo.host(2)}:0", "-store", str(cache_dir),
                                "-out", str(work / "out-2"), "-mode", "adaptive",
                                "-peers", "4", "-pipeline", "256", "-max-batch", "4",
                                "-timeout", f"{args.timeout}s",
                            ))
                            info = read_json_line(p2, args.timeout)
                            resume_s = time.monotonic() - t1
                            if digest(work / "out-2") != expected:
                                raise RuntimeError("resume SHA-256 mismatch")
                            cached = info["transfer"]["cached_bytes"]
                            dl = info["transfer"]["downloaded_bytes"]
                            rec = {
                                "experiment": "fault_resume", "mode": mode, "param": pct,
                                "nodes": 1, "rtt_ms": args.rtt_ms, "trial": rep, "size_bytes": size_bytes,
                                "kill_time_seconds": round(pre_s, 4),
                                "origin_uploaded_ratio_at_kill": None,
                                "max_peer_pct_at_kill": None,
                                "completed_receivers": 1, "total_receivers": 1,
                                "survival_rate": 1.0,
                                "makespan_seconds": round(resume_s, 6),
                                "cached_bytes": cached, "downloaded_bytes": dl,
                            }
                        else:
                            url = f"http://{topo.host(1)}:{args.port}/{ds_path.name}"
                            srv = pg.start(
                                *topo.cmd(1, "python3", "-m", "http.server", str(args.port), "--bind", topo.host(1), "--directory", str(work)),
                                stdout=subprocess.DEVNULL,
                            )
                            wait_http_ready(topo, url, srv)
                            out_p = work / "out-2"
                            t0 = time.monotonic()
                            p1 = pg.start(*topo.cmd(
                                2, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                "-o", str(out_p), url,
                            ))
                            while p1.poll() is None and time.monotonic() - t0 < args.timeout:
                                if out_p.exists() and out_p.stat().st_size >= target_bytes:
                                    pg.stop_one(p1, force=True)
                                    break
                                time.sleep(0.05)
                            pre_s = time.monotonic() - t0
                            if out_p.exists():
                                out_p.unlink()
                            # 传统无状态 HTTP/SCP 中断后重新拉取全量文件.
                            t1 = time.monotonic()
                            p2 = pg.start(*topo.cmd(
                                2, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                "-o", str(out_p), url,
                            ))
                            p2.communicate(timeout=args.timeout + 4)
                            resume_s = time.monotonic() - t1
                            if p2.returncode != 0 or digest(out_p) != expected:
                                raise RuntimeError("HTTP resume SHA-256 mismatch")
                            rec = {
                                "experiment": "fault_resume", "mode": mode, "param": pct,
                                "nodes": 1, "rtt_ms": args.rtt_ms, "trial": rep, "size_bytes": size_bytes,
                                "kill_time_seconds": round(pre_s, 4),
                                "origin_uploaded_ratio_at_kill": None,
                                "max_peer_pct_at_kill": None,
                                "completed_receivers": 1, "total_receivers": 1,
                                "survival_rate": 1.0,
                                "makespan_seconds": round(resume_s, 6),
                                "cached_bytes": 0, "downloaded_bytes": size_bytes,
                            }
                        records.append(rec)
                    finally:
                        pg.stop_all()
                        topo.close()

    # E7c: 并发节点中途退网 Churn (0%, 20%, 40% 接收节点在下载中途退出).
    for churn_pct in (0, 20, 40):
        for rep in range(1, args.repeat + 1):
            print(f"[fault-churn] churn={churn_pct}% nodes={args.nodes} rep={rep}", flush=True)
            with tempfile.TemporaryDirectory(prefix="ycn-churn-") as tmp:
                work = Path(tmp)
                ds_path = work / "dataset.bin"
                write_random_pieces(ds_path, n_pieces, piece_size, args.seed + rep)
                expected = digest(ds_path)
                topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), args.nodes, args.rtt_ms)
                pg = ProcGroup(log_handle)
                try:
                    topo.setup()
                    setup_pki(topo, args.binary, work, args.nodes, log_handle, args.timeout)
                    tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                    pub = pg.start(*topo.cmd(
                        1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                        "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                        "-store", str(work / "origin-cache"), "-file", str(ds_path),
                        "-piece-size", str(piece_size),
                    ))
                    task_id = read_json_line(pub, args.timeout)["id"]
                    t0 = time.monotonic()
                    procs = {}
                    for i in range(2, args.nodes + 2):
                        procs[i] = pg.start(*topo.cmd(
                            i, str(args.binary), "fetch", "-identity", str(work / f"id-{i}"),
                            "-tracker", tracker, "-id", task_id, "-host", topo.host(i),
                            "-listen", f"{topo.host(i)}:0", "-store", str(work / f"cache-{i}"),
                            "-out", str(work / f"out-{i}"), "-mode", "adaptive",
                            "-peers", "8", "-pipeline", "256", "-max-batch", "16",
                            "-timeout", f"{args.timeout}s", "-keep-seeding",
                        ))
                    n_kill = round(args.nodes * churn_pct / 100.0)
                    kill_ids = set(list(procs.keys())[:n_kill])
                    churn_kill_time = 0.0
                    if kill_ids:
                        # 监控接收端平均缓存进度达到 30% 时在传输中途强制下线部分节点.
                        target_total = max(1, int(args.nodes * n_pieces * 0.30))
                        while time.monotonic() - t0 < args.timeout:
                            total_cached = 0
                            for i in range(2, args.nodes + 2):
                                cdir = work / f"cache-{i}"
                                if cdir.exists():
                                    total_cached += sum(1 for f in cdir.rglob("*") if f.is_file() and not f.name.startswith("."))
                            if total_cached >= target_total:
                                churn_kill_time = time.monotonic() - t0
                                for idx in kill_ids:
                                    pg.stop_one(procs[idx], force=True)
                                break
                            time.sleep(0.1)
                    survivors = [(idx, p) for idx, p in procs.items() if idx not in kill_ids]
                    def _collect_surv(item):
                        idx, p = item
                        try:
                            read_json_line(p, args.timeout)
                            ok = (work / f"out-{idx}").exists() and digest(work / f"out-{idx}") == expected
                            return ok, time.monotonic() - t0
                        except Exception:
                            return False, None
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(survivors))) as ex:
                        res = list(ex.map(_collect_surv, survivors))
                    ok_count = sum(1 for ok, _ in res if ok)
                    ok_times = [t for ok, t in res if ok and t is not None]
                    records.append({
                        "experiment": "fault_churn", "mode": "adaptive", "param": churn_pct,
                        "nodes": args.nodes, "rtt_ms": args.rtt_ms, "trial": rep, "size_bytes": size_bytes,
                        "kill_time_seconds": round(churn_kill_time, 3),
                        "origin_uploaded_ratio_at_kill": None,
                        "max_peer_pct_at_kill": None,
                        "completed_receivers": ok_count, "total_receivers": len(survivors),
                        "survival_rate": round(ok_count / max(1, len(survivors)), 4),
                        "makespan_seconds": round(max(ok_times), 6) if ok_times else None,
                        "cached_bytes": 0, "downloaded_bytes": size_bytes * ok_count,
                    })
                finally:
                    pg.stop_all()
                    topo.close()

    _export_records(out, records)


# ---------------------------------------------------------------------------
# E8: 私有化安全隔离与 Kubo/IPFS 融合实测 (kubo)
# ---------------------------------------------------------------------------

def _wait_kubo_ready(topo: Topology, idx: int, binary: Path, ipfs_bin: str, repo: Path, log_handle, timeout: float = 20) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if (repo / "api").exists():
            try:
                raw = bounded_run(
                    topo.cmd(idx, str(binary), "kubo", "id", "-repo", str(repo), "-ipfs", ipfs_bin),
                    log_handle, 5,
                )
                info = json.loads(raw)
                prefix = f"/ip4/{topo.host(idx)}/tcp/"
                for addr in info.get("Addresses", []):
                    if addr.startswith(prefix):
                        return addr
            except Exception:
                pass
        time.sleep(0.15)
    raise TimeoutError(f"Kubo daemon on node-{idx} 未就绪")


def run_kubo_suite(args, out: Path, log_handle):
    ipfs_bin = args.ipfs_binary
    if shutil.which(ipfs_bin) is None and not os.access(ipfs_bin, os.X_OK):
        raise RuntimeError(f"找不到 Kubo 可执行文件: {ipfs_bin}")

    # 1. 安全隔离验证矩阵 (在完全无默认路由的 NetEm 隔离网络命名空间中实测).
    security_checks = []
    print("[kubo-security] 运行隔离私网安全验收矩阵...", flush=True)
    with tempfile.TemporaryDirectory(prefix="ycn-sec-") as tmp:
        work = Path(tmp)
        topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), 2, args.rtt_ms)
        pg = ProcGroup(log_handle)
        try:
            topo.setup()
            # (a) 验证无默认路由 (断网隔离).
            route_out = bounded_run(topo.cmd(1, "ip", "route"), log_handle, 5)
            no_default = "default" not in route_out
            security_checks.append({
                "check": "airgap_zero_default_route", "category": "网络隔离",
                "expected": "无公网默认路由", "passed": no_default,
                "detail": route_out.strip().replace("\n", " | "),
            })

            # (b) 私有 CA mTLS 认证: 同域成员通过, 外部 CA 成员被 TLS 握手拒绝.
            auth = setup_pki(topo, args.binary, work, 2, log_handle, args.timeout)
            outsider_auth = work / "outsider-ca"
            bounded_run(topo.cmd(0, str(args.binary), "network", "init", "-authority", str(outsider_auth)), log_handle, args.timeout)
            bounded_run(
                topo.cmd(0, str(args.binary), "network", "issue", "-authority", str(outsider_auth),
                         "-name", "outsider", "-hosts", topo.host(3), "-out", str(work / "id-outsider")),
                log_handle, args.timeout,
            )
            tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
            ds_path = work / "sec.bin"
            write_random_pieces(ds_path, 4, 262144, args.seed)
            expected = digest(ds_path)
            pub = pg.start(*topo.cmd(
                1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                "-store", str(work / "origin-cache"), "-file", str(ds_path), "-piece-size", "262144",
            ))
            task_id = read_json_line(pub, args.timeout)["id"]

            # 合法成员下载成功.
            p_ok = pg.start(*topo.cmd(
                2, str(args.binary), "fetch", "-identity", str(work / "id-2"),
                "-tracker", tracker, "-id", task_id, "-host", topo.host(2),
                "-listen", f"{topo.host(2)}:0", "-store", str(work / "cache-2"),
                "-out", str(work / "out-ok"), "-timeout", "30s",
            ))
            read_json_line(p_ok, 30)
            mtls_ok = digest(work / "out-ok") == expected
            security_checks.append({
                "check": "mtls_authorized_member", "category": "mTLS 准入",
                "expected": "同域成员验证并完成传输", "passed": mtls_ok,
                "detail": f"sha256={expected[:16]}...",
            })

            # 外部 CA 越权访问 Tracker 必须被拒绝.
            bad_res = subprocess.run(
                topo.cmd(3, str(args.binary), "tasks", "-identity", str(work / "id-outsider"), "-tracker", tracker),
                capture_output=True, text=True, timeout=10, check=False,
            )
            mtls_reject = bad_res.returncode != 0
            security_checks.append({
                "check": "mtls_foreign_ca_rejected", "category": "mTLS 隔离",
                "expected": "异域 CA 证书在 TLS 握手阶段被拒绝", "passed": mtls_reject,
                "detail": (bad_res.stderr or "").strip().splitlines()[-1] if bad_res.stderr else f"rc={bad_res.returncode}",
            })

            # (c) 数据篡改检测: 破坏缓存块后, 重新拉取会检测 SHA-256 失败并自动修复.
            cache_files = [f for f in (work / "cache-2").rglob("*") if f.is_file()]
            corrupted_file = cache_files[0]
            corrupted_file.write_bytes(b"TAMPERED" * (corrupted_file.stat().st_size // 8))
            p_heal = pg.start(*topo.cmd(
                2, str(args.binary), "fetch", "-identity", str(work / "id-2"),
                "-tracker", tracker, "-id", task_id, "-host", topo.host(2),
                "-listen", f"{topo.host(2)}:0", "-store", str(work / "cache-2"),
                "-out", str(work / "out-healed"), "-timeout", "30s",
            ))
            heal_info = read_json_line(p_heal, 30)
            tamper_healed = (digest(work / "out-healed") == expected) and (heal_info["transfer"]["downloaded_bytes"] > 0)
            security_checks.append({
                "check": "corrupted_piece_detected_and_healed", "category": "完整性校验",
                "expected": "检出篡改缓存块并从可信同伴自动重拉", "passed": tamper_healed,
                "detail": f"redownloaded={heal_info['transfer']['downloaded_bytes']}B, cached={heal_info['transfer']['cached_bytes']}B",
            })

            # (d) 私有 Kubo Swarm Key 隔离与 Bitswap 恢复.
            # 注意 Unix RPC socket 路径需 <= 107 字节, 因此使用 /tmp 短路径.
            kubo_base = Path(tempfile.mkdtemp(prefix="yk-", dir="/tmp"))
            try:
                r1, r2, r3 = kubo_base / "k1", kubo_base / "k2", kubo_base / "k3"
                bounded_run(topo.cmd(1, str(args.binary), "kubo", "init", "-repo", str(r1), "-ipfs", ipfs_bin,
                                     "-swarm-key", str(auth / "swarm.key"), "-listen", topo.host(1), "-swarm-port", "4101"), log_handle, 20)
                bounded_run(topo.cmd(2, str(args.binary), "kubo", "init", "-repo", str(r2), "-ipfs", ipfs_bin,
                                     "-swarm-key", str(auth / "swarm.key"), "-listen", topo.host(2), "-swarm-port", "4102"), log_handle, 20)
                bounded_run(topo.cmd(3, str(args.binary), "kubo", "init", "-repo", str(r3), "-ipfs", ipfs_bin,
                                     "-swarm-key", str(outsider_auth / "swarm.key"), "-listen", topo.host(3), "-swarm-port", "4103"), log_handle, 20)
                # 核对私有配置无公网 DHT / Bootstrap / mDNS.
                cfg1 = json.loads((r1 / "config").read_text())
                no_public = (cfg1["Bootstrap"] == [] and cfg1["Routing"]["Type"] == "none"
                             and cfg1["Discovery"]["MDNS"]["Enabled"] is False and cfg1["Addresses"]["Gateway"] == [])
                security_checks.append({
                    "check": "kubo_zero_public_dht_profile", "category": "去公网化配置",
                    "expected": "Bootstrap=[], Routing=none, MDNS=false, Gateway=[]", "passed": no_public,
                    "detail": f"Routing={cfg1['Routing']['Type']}, Bootstrap={cfg1['Bootstrap']}",
                })

                pg.start(*topo.cmd(1, str(args.binary), "kubo", "daemon", "-repo", str(r1), "-ipfs", ipfs_bin), stdout=subprocess.DEVNULL)
                pg.start(*topo.cmd(2, str(args.binary), "kubo", "daemon", "-repo", str(r2), "-ipfs", ipfs_bin), stdout=subprocess.DEVNULL)
                pg.start(*topo.cmd(3, str(args.binary), "kubo", "daemon", "-repo", str(r3), "-ipfs", ipfs_bin), stdout=subprocess.DEVNULL)
                addr1 = _wait_kubo_ready(topo, 1, args.binary, ipfs_bin, r1, log_handle)
                _wait_kubo_ready(topo, 2, args.binary, ipfs_bin, r2, log_handle)
                _wait_kubo_ready(topo, 3, args.binary, ipfs_bin, r3, log_handle)

                # 同 Swarm Key 建连成功 + 发布 CID + Bitswap 恢复.
                bounded_run(topo.cmd(2, str(args.binary), "kubo", "connect", "-repo", str(r2), "-ipfs", ipfs_bin, "-peer", addr1), log_handle, 15)
                pg.stop_one(pub)
                pub_k = pg.start(*topo.cmd(
                    1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                    "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                    "-store", str(work / "origin-cache"), "-file", str(ds_path),
                    "-piece-size", "262144", "-kubo-repo", str(r1),
                ), env={**os.environ, "PATH": f"{Path(ipfs_bin).parent}:{os.environ.get('PATH', '')}"})
                pub_k_info = read_json_line(pub_k, 30)
                bounded_run(
                    topo.cmd(2, str(args.binary), "kubo", "restore", "-repo", str(r2), "-ipfs", ipfs_bin,
                             "-identity", str(work / "id-2"), "-tracker", tracker,
                             "-id", pub_k_info["id"], "-out", str(work / "restored.bin")),
                    log_handle, 30,
                )
                same_key_ok = bool(pub_k_info.get("cid")) and digest(work / "restored.bin") == expected
                security_checks.append({
                    "check": "kubo_same_swarm_key_bitswap", "category": "Swarm Key 互通",
                    "expected": "同密钥私网 Bitswap 恢复且 CID/SHA-256 一致", "passed": same_key_ok,
                    "detail": f"cid={pub_k_info.get('cid', '')}",
                })

                # 异 Swarm Key 建连必须失败.
                wrong_res = subprocess.run(
                    topo.cmd(3, str(args.binary), "kubo", "connect", "-repo", str(r3), "-ipfs", ipfs_bin, "-peer", addr1),
                    capture_output=True, text=True, timeout=10, check=False,
                )
                wrong_key_reject = wrong_res.returncode != 0
                security_checks.append({
                    "check": "kubo_wrong_swarm_key_rejected", "category": "Swarm Key 隔离",
                    "expected": "不同 Swarm Key 节点被 Libp2p PNET 拒绝", "passed": wrong_key_reject,
                    "detail": (wrong_res.stderr or "").strip().splitlines()[-1] if wrong_res.stderr else f"rc={wrong_res.returncode}",
                })
            finally:
                pg.stop_all()
                shutil.rmtree(kubo_base, ignore_errors=True)
        finally:
            pg.stop_all()
            topo.close()

    (out / "security_checks.json").write_text(json.dumps(security_checks, ensure_ascii=False, indent=2))

    # 2. 融合性能对比: HTTP vs 纯私有 Kubo Bitswap vs YatComNet vs YatComNet+Kubo Pin.
    perf_records = []
    node_counts = [int(x) for x in args.kubo_nodes.split(",")]
    piece_size = args.piece_size
    n_pieces = (args.size_mib << 20) // piece_size
    size_bytes = n_pieces * piece_size
    path_env = {**os.environ, "PATH": f"{Path(ipfs_bin).parent}:{os.environ.get('PATH', '')}"}

    for n_recv in node_counts:
        for rep in range(1, args.repeat + 1):
            for mode in ("http", "kubo-bitswap", "yatcomnet", "yatcomnet-kubo"):
                print(f"[kubo-perf] mode={mode} nodes={n_recv} size={args.size_mib}MiB rep={rep}", flush=True)
                with tempfile.TemporaryDirectory(prefix="ycn-kp-") as tmp:
                    work = Path(tmp)
                    ds_path = work / "dataset.bin"
                    write_random_pieces(ds_path, n_pieces, piece_size, args.seed + rep)
                    expected = digest(ds_path)
                    topo = Topology(_BaseArgs(args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct), n_recv, args.rtt_ms)
                    pg = ProcGroup(log_handle)
                    kubo_base = Path(tempfile.mkdtemp(prefix="ykp-", dir="/tmp"))
                    try:
                        topo.setup()
                        if mode == "http":
                            url = f"http://{topo.host(1)}:{args.port}/{ds_path.name}"
                            srv = pg.start(
                                *topo.cmd(1, "python3", "-m", "http.server", str(args.port), "--bind", topo.host(1), "--directory", str(work)),
                                stdout=subprocess.DEVNULL,
                            )
                            wait_http_ready(topo, url, srv)
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = [
                                pg.start(*topo.cmd(
                                    i, "curl", "-fsS", "--noproxy", "*", "--max-time", str(args.timeout),
                                    "-o", str(work / f"out-{i}"), url,
                                ))
                                for i in range(2, n_recv + 2)
                            ]
                            def _wh(p):
                                p.communicate(timeout=args.timeout + 4)
                                if p.returncode != 0:
                                    raise RuntimeError(f"curl failed {p.returncode}")
                                return time.monotonic() - t0
                            with concurrent.futures.ThreadPoolExecutor(max_workers=n_recv) as ex:
                                times = list(ex.map(_wh, procs))
                            tx1 = topo.tx()
                            for i in range(2, n_recv + 2):
                                if digest(work / f"out-{i}") != expected:
                                    raise RuntimeError("HTTP SHA-256 mismatch")
                            rec = {
                                "experiment": "kubo_perf", "mode": mode, "nodes": n_recv, "rtt_ms": args.rtt_ms,
                                "trial": rep, "size_bytes": size_bytes,
                                "makespan_seconds": round(max(times), 6),
                                "aggregate_payload_mbit_s": round(size_bytes * n_recv * 8 / max(max(times), 1e-6) / 1e6, 3),
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "source_tx_ratio": round((tx1 - tx0) / (size_bytes * n_recv), 4) if tx0 is not None else None,
                                "cid_verified": False,
                            }
                        elif mode == "kubo-bitswap":
                            auth = work / "auth"
                            bounded_run(topo.cmd(0, str(args.binary), "network", "init", "-authority", str(auth)), log_handle, 20)
                            repos = {}
                            addrs = {}
                            for i in range(1, n_recv + 2):
                                repo = kubo_base / f"r{i}"
                                repos[i] = repo
                                bounded_run(topo.cmd(
                                    i, str(args.binary), "kubo", "init", "-repo", str(repo), "-ipfs", ipfs_bin,
                                    "-swarm-key", str(auth / "swarm.key"), "-listen", topo.host(i), "-swarm-port", str(4200 + i),
                                ), log_handle, 20)
                                pg.start(*topo.cmd(i, str(args.binary), "kubo", "daemon", "-repo", str(repo), "-ipfs", ipfs_bin),
                                         stdout=subprocess.DEVNULL)
                            for i in range(1, n_recv + 2):
                                addrs[i] = _wait_kubo_ready(topo, i, args.binary, ipfs_bin, repos[i], log_handle, timeout=30)
                            # 构建私网连接拓扑: 每个接收端连接源端并连接相邻接收端以启用 Bitswap 多源协作.
                            for i in range(2, n_recv + 2):
                                bounded_run(topo.cmd(i, str(args.binary), "kubo", "connect", "-repo", str(repos[i]),
                                                     "-ipfs", ipfs_bin, "-peer", addrs[1]), log_handle, 15)
                                for j in range(2, i):
                                    bounded_run(topo.cmd(i, str(args.binary), "kubo", "connect", "-repo", str(repos[i]),
                                                         "-ipfs", ipfs_bin, "-peer", addrs[j]), log_handle, 15)
                            # 源端导入文件并获取 CIDv1 (与 YatComNet 完全一致的分块参数).
                            env1 = {**path_env, "IPFS_PATH": str(repos[1]), "LIBP2P_FORCE_PNET": "1"}
                            cid = bounded_run(
                                topo.cmd(1, ipfs_bin, "add", "--quieter", "--cid-version=1", "--chunker=size-262144",
                                         "--raw-leaves=true", str(ds_path)),
                                log_handle, 60, env=env1,
                            ).strip()
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            def _kubo_cat(idx):
                                env_i = {**path_env, "IPFS_PATH": str(repos[idx]), "LIBP2P_FORCE_PNET": "1"}
                                out_file = work / f"out-{idx}"
                                with out_file.open("wb") as fh:
                                    subprocess.run(
                                        topo.cmd(idx, ipfs_bin, "cat", cid),
                                        stdout=fh, stderr=log_handle, env=env_i, check=True, timeout=args.timeout,
                                    )
                                return time.monotonic() - t0
                            with concurrent.futures.ThreadPoolExecutor(max_workers=n_recv) as ex:
                                times = list(ex.map(_kubo_cat, range(2, n_recv + 2)))
                            tx1 = topo.tx()
                            for i in range(2, n_recv + 2):
                                if digest(work / f"out-{i}") != expected:
                                    raise RuntimeError("Kubo Bitswap SHA-256 mismatch")
                            rec = {
                                "experiment": "kubo_perf", "mode": mode, "nodes": n_recv, "rtt_ms": args.rtt_ms,
                                "trial": rep, "size_bytes": size_bytes,
                                "makespan_seconds": round(max(times), 6),
                                "aggregate_payload_mbit_s": round(size_bytes * n_recv * 8 / max(max(times), 1e-6) / 1e6, 3),
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "source_tx_ratio": round((tx1 - tx0) / (size_bytes * n_recv), 4) if tx0 is not None else None,
                                "cid_verified": True,
                            }
                        else:
                            use_kubo = (mode == "yatcomnet-kubo")
                            auth = setup_pki(topo, args.binary, work, n_recv, log_handle, args.timeout)
                            tracker = start_tracker(topo, pg, args.binary, work, args.port, args.timeout)
                            repos = {}
                            if use_kubo:
                                for i in range(1, n_recv + 2):
                                    repo = kubo_base / f"y{i}"
                                    repos[i] = repo
                                    bounded_run(topo.cmd(
                                        i, str(args.binary), "kubo", "init", "-repo", str(repo), "-ipfs", ipfs_bin,
                                        "-swarm-key", str(auth / "swarm.key"), "-listen", topo.host(i), "-swarm-port", str(4300 + i),
                                    ), log_handle, 20)
                                    pg.start(*topo.cmd(i, str(args.binary), "kubo", "daemon", "-repo", str(repo), "-ipfs", ipfs_bin),
                                             stdout=subprocess.DEVNULL)
                                for i in range(1, n_recv + 2):
                                    _wait_kubo_ready(topo, i, args.binary, ipfs_bin, repos[i], log_handle, timeout=30)
                            kubo_pub_flag = ("-kubo-repo", str(repos[1])) if use_kubo else ()
                            pub = pg.start(
                                *topo.cmd(
                                    1, str(args.binary), "publish", "-identity", str(work / "id-1"),
                                    "-tracker", tracker, "-host", topo.host(1), "-listen", f"{topo.host(1)}:0",
                                    "-store", str(work / "origin-cache"), "-file", str(ds_path),
                                    "-piece-size", str(piece_size), *kubo_pub_flag,
                                ),
                                env=path_env,
                            )
                            pub_info = read_json_line(pub, 60)
                            task_id = pub_info["id"]
                            tx0 = topo.tx()
                            t0 = time.monotonic()
                            procs = []
                            for i in range(2, n_recv + 2):
                                kflag = ("-kubo-repo", str(repos[i])) if use_kubo else ()
                                procs.append(pg.start(
                                    *topo.cmd(
                                        i, str(args.binary), "fetch", "-identity", str(work / f"id-{i}"),
                                        "-tracker", tracker, "-id", task_id, "-host", topo.host(i),
                                        "-listen", f"{topo.host(i)}:0", "-store", str(work / f"cache-{i}"),
                                        "-out", str(work / f"out-{i}"), "-mode", "adaptive",
                                        "-peers", "8", "-pipeline", "256", "-max-batch", "16",
                                        "-timeout", f"{args.timeout}s", "-keep-seeding", *kflag,
                                    ),
                                    env=path_env,
                                ))
                            def _wp(p):
                                read_json_line(p, args.timeout)
                                return time.monotonic() - t0
                            with concurrent.futures.ThreadPoolExecutor(max_workers=n_recv) as ex:
                                times = list(ex.map(_wp, procs))
                            tx1 = topo.tx()
                            for i in range(2, n_recv + 2):
                                if digest(work / f"out-{i}") != expected:
                                    raise RuntimeError(f"{mode} SHA-256 mismatch")
                            rec = {
                                "experiment": "kubo_perf", "mode": mode, "nodes": n_recv, "rtt_ms": args.rtt_ms,
                                "trial": rep, "size_bytes": size_bytes,
                                "makespan_seconds": round(max(times), 6),
                                "aggregate_payload_mbit_s": round(size_bytes * n_recv * 8 / max(max(times), 1e-6) / 1e6, 3),
                                "source_tx_bytes": (tx1 - tx0) if tx0 is not None else None,
                                "source_tx_ratio": round((tx1 - tx0) / (size_bytes * n_recv), 4) if tx0 is not None else None,
                                "cid_verified": bool(pub_info.get("cid")),
                            }
                        perf_records.append(rec)
                    finally:
                        pg.stop_all()
                        shutil.rmtree(kubo_base, ignore_errors=True)
                        topo.close()

    _export_records(out, perf_records)


def _export_records(out: Path, records: list[dict]):
    with (out / "trials.jsonl").open("w") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    if records:
        fields = list(records[0].keys())
        with (out / "summary.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            w.writerows(records)


def parse():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scenario", choices=["dedup", "fault", "kubo"])
    p.add_argument("--binary", type=lambda x: Path(x).resolve(), default=Path("bin/yatcomnet").resolve())
    p.add_argument("--ipfs-binary", default="/usr/local/bin/ipfs")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--nodes", type=int, default=10)
    p.add_argument("--kubo-nodes", default="1,5,10")
    p.add_argument("--rtt-ms", type=float, default=50.0)
    p.add_argument("--size-mib", type=int, default=32)
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--seed", type=int, default=202612)
    p.add_argument("--netem", action="store_true")
    p.add_argument("--rate-mbit", type=int, default=100)
    p.add_argument("--slow-mbit", type=int, default=25)
    p.add_argument("--loss-pct", type=float, default=0.02)
    p.add_argument("--port", type=int, default=19443)
    p.add_argument("--piece-size", type=int, default=1 << 20)
    p.add_argument("--mutation-pcts", default="0,10,25,50,100")
    p.add_argument("--dup-pcts", default="0,25,50,75")
    p.add_argument("--timeout", type=int, default=180)
    return p.parse_args()


def main():
    args = parse()
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out / "scenario.log").open("w") as log_handle:
        if args.scenario == "dedup":
            run_dedup_suite(args, args.out, log_handle)
        elif args.scenario == "fault":
            run_fault_suite(args, args.out, log_handle)
        elif args.scenario == "kubo":
            run_kubo_suite(args, args.out, log_handle)


if __name__ == "__main__":
    main()
