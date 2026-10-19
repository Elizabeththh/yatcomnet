"""YatComNet 全维度综合实验编排 (基于 Prefect Flow 顺序无干扰执行)."""

import argparse
import asyncio
import json
from pathlib import Path
import shutil

from _run import PROJECT_DIR

from .flows import netem, scenario

DEFAULT_IMAGE = "yatcomnet-netem-full:ubuntu24.04"
DEFAULT_IPFS = shutil.which("ipfs") or "ipfs"
MANIFEST_PATH = PROJECT_DIR / "_running" / "yatcomnet" / "comprehensive_manifest.json"


def _load_manifest(path: Path) -> dict:
    if path.exists():
        return json.loads(path.read_text())
    return {}


def _save_manifest(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2))


async def _run_e1_scale(img: str) -> dict:
    # E1a: 32 MiB 规模扩展曲线 (1, 5, 10, 20, 30 节点, 3 轮).
    p_main = await netem(
        nodes=[1, 5, 10, 20, 30], rtt_ms=[50], modes=["http", "fixed", "adaptive"],
        size_mib=32, repeat=3, rate_mbit=100, slow_mbit=25, loss_pct=0.02,
        piece_size=1 << 20, timeout_s=360, container_image=img, label="e1-scale",
    )
    return {"main": p_main}


async def _run_e1_scale50(img: str) -> dict:
    # E1a-50: 32 MiB 50 节点扩展终点 (HTTP, Fixed, Adaptive 各 3 轮).
    p_50 = await netem(
        nodes=[50], rtt_ms=[50], modes=["http", "fixed", "adaptive"],
        size_mib=32, repeat=3, rate_mbit=100, slow_mbit=25, loss_pct=0.02,
        piece_size=1 << 20, timeout_s=420, container_image=img, label="e1-scale50",
    )
    return {"n50": p_50}


async def _run_e1_ablation(img: str) -> dict:
    # E1b: 五方案完整消融对照 (HTTP, SCP, 仅源端, 固定分块, 自适应).
    p = await netem(
        nodes=[1, 10, 20], rtt_ms=[50], modes=["http", "scp", "origin-only", "fixed", "adaptive"],
        size_mib=16, repeat=3, rate_mbit=100, slow_mbit=25, loss_pct=0.02,
        piece_size=1 << 20, timeout_s=240, container_image=img, label="e1-ablation",
    )
    return {"ablation": p}


async def _run_e2_hetero(img: str) -> dict:
    # E2: 异构带宽比扫描 (1:1, 2:1, 4:1, 10:1) + 高 BDP 异构 (400/25 Mbit/s), 开启 debug 采集批次日志.
    out = {}
    for slow in (100, 50, 25, 10):
        out[f"100_{slow}"] = await netem(
            nodes=[10], rtt_ms=[100], modes=["http", "fixed", "adaptive"],
            size_mib=16, repeat=3, rate_mbit=100, slow_mbit=slow, loss_pct=0.02,
            piece_size=262144, max_batch=16, debug_ycn=True, timeout_s=240,
            container_image=img, label=f"e2-hetero-100-{slow}",
        )
    out["400_25"] = await netem(
        nodes=[10], rtt_ms=[100], modes=["http", "fixed", "adaptive"],
        size_mib=32, repeat=3, rate_mbit=400, slow_mbit=25, loss_pct=0.02,
        piece_size=262144, max_batch=16, debug_ycn=True, timeout_s=240,
        container_image=img, label="e2-hetero-400-25",
    )
    return out


async def _run_e3_rtt(img: str) -> dict:
    # E3a: 广域网 RTT 扫描 (10, 50, 100, 150, 200 ms).
    p = await netem(
        nodes=[10], rtt_ms=[10, 50, 100, 150, 200], modes=["http", "fixed", "adaptive"],
        size_mib=16, repeat=3, rate_mbit=100, slow_mbit=25, loss_pct=0.02,
        piece_size=262144, timeout_s=240, container_image=img, label="e3-rtt",
    )
    return {"rtt": p}


async def _run_e3_loss(img: str) -> dict:
    # E3b: 链路丢包鲁棒性扫描 (0%, 0.05%, 0.2%, 0.5%, 1.0%).
    out = {}
    for loss in (0.0, 0.05, 0.2, 0.5, 1.0):
        tag = str(loss).replace(".", "p")
        out[f"loss_{tag}"] = await netem(
            nodes=[10], rtt_ms=[50], modes=["http", "fixed", "adaptive"],
            size_mib=16, repeat=3, rate_mbit=100, slow_mbit=25, loss_pct=loss,
            piece_size=524288, timeout_s=300, container_image=img, label=f"e3-loss-{tag}",
        )
    return out


async def _run_e4_tuning(img: str) -> dict:
    # E4: 协议参数正交敏感性调优 (分块大小, 流水线深度, 并发连接数, 最大自适应批次).
    out = {"piece": {}, "pipeline": {}, "peers": {}, "batch": {}}
    for ps in (65536, 262144, 1048576, 4194304):
        out["piece"][str(ps)] = await netem(
            nodes=[10], rtt_ms=[100], modes=["fixed", "adaptive"],
            size_mib=16, repeat=3, rate_mbit=200, slow_mbit=50, loss_pct=0.02,
            piece_size=ps, pipeline=256, max_batch=16, peers=8,
            timeout_s=240, container_image=img, label=f"e4-piece-{ps // 1024}k",
        )
    for pl in (4, 16, 64, 256, 512):
        out["pipeline"][str(pl)] = await netem(
            nodes=[10], rtt_ms=[100], modes=["adaptive"],
            size_mib=16, repeat=3, rate_mbit=200, slow_mbit=50, loss_pct=0.02,
            piece_size=1048576, pipeline=pl, max_batch=16, peers=8,
            timeout_s=240, container_image=img, label=f"e4-pipe-{pl}",
        )
    for pr in (1, 2, 4, 8, 12):
        out["peers"][str(pr)] = await netem(
            nodes=[10], rtt_ms=[100], modes=["adaptive"],
            size_mib=16, repeat=3, rate_mbit=200, slow_mbit=50, loss_pct=0.02,
            piece_size=262144, pipeline=256, max_batch=16, peers=pr,
            timeout_s=240, container_image=img, label=f"e4-peers-{pr}",
        )
    for mb in (1, 2, 4, 8, 16):
        out["batch"][str(mb)] = await netem(
            nodes=[10], rtt_ms=[100], modes=["adaptive"],
            size_mib=16, repeat=3, rate_mbit=200, slow_mbit=50, loss_pct=0.02,
            piece_size=262144, pipeline=256, max_batch=mb, peers=8,
            timeout_s=240, container_image=img, label=f"e4-batch-{mb}",
        )
    return out


async def _run_e5_size(img: str) -> dict:
    # E5: 数据集规模扩展性 (4, 16, 32, 64, 128 MiB).
    out = {}
    for sz, rep in ((4, 3), (16, 3), (32, 3), (64, 3), (128, 2)):
        out[str(sz)] = await netem(
            nodes=[10], rtt_ms=[50], modes=["http", "adaptive"],
            size_mib=sz, repeat=rep, rate_mbit=100, slow_mbit=25, loss_pct=0.02,
            piece_size=1 << 20, timeout_s=360, container_image=img, label=f"e5-size-{sz}m",
        )
    return out


async def _run_e6_dedup(img: str) -> dict:
    # E6: 内容寻址增量同步与文件内重复块去重.
    p = await scenario(
        kind="dedup", nodes=10, rtt_ms=50.0, size_mib=16, repeat=3,
        rate_mbit=100, slow_mbit=25, loss_pct=0.02, piece_size=524288,
        mutation_pcts=[0, 10, 25, 50, 100], dup_pcts=[0, 25, 50, 75],
        timeout_s=240, container_image=img, label="e6-dedup",
    )
    return {"dedup": p}


async def _run_e7_fault(img: str) -> dict:
    # E7: 源端中途掉线, 接收端断点续传, 并发节点退网 Churn.
    p = await scenario(
        kind="fault", nodes=10, rtt_ms=50.0, size_mib=16, repeat=3,
        rate_mbit=100, slow_mbit=25, loss_pct=0.02, piece_size=524288,
        timeout_s=240, container_image=img, label="e7-fault",
    )
    return {"fault": p}


async def _run_e8_kubo(img: str, ipfs_bin: str) -> dict:
    # E8: 私有化安全隔离矩阵 + Kubo/IPFS 融合性能实测.
    p = await scenario(
        kind="kubo", kubo_nodes=[1, 5, 10], rtt_ms=50.0, size_mib=16, repeat=3,
        rate_mbit=100, slow_mbit=25, loss_pct=0.02, piece_size=1 << 20,
        timeout_s=240, container_image=img, ipfs_binary=ipfs_bin, label="e8-kubo",
    )
    return {"kubo": p}


async def _run_fixed_batch_control(img: str) -> dict:
    path = await netem(
        nodes=[10], rtt_ms=[100], modes=["fixed", "fixed-4", "fixed-16", "adaptive"],
        size_mib=32, repeat=3, rate_mbit=400, slow_mbit=25, loss_pct=0.02,
        piece_size=262144, max_batch=16, pipeline=256, debug_ycn=True,
        seed=34107, timeout_s=240, container_image=img, label="fixed-batch-control",
    )
    return {"400-25": path}


async def _run_source_egress(img: str, source_rate: int) -> dict:
    path = await netem(
        nodes=[10], rtt_ms=[50], modes=["http", "origin-only", "adaptive"],
        size_mib=16, repeat=3, rate_mbit=100, source_rate_mbit=source_rate,
        slow_mbit=25, loss_pct=0.02, piece_size=262144, pipeline=256, max_batch=16,
        seed=34107, timeout_s=240, container_image=img, label=f"source-egress-{source_rate}",
    )
    return {str(source_rate): path}


SUITES = {
    "e1_scale": lambda img, _ipfs: _run_e1_scale(img),
    "e1_scale50": lambda img, _ipfs: _run_e1_scale50(img),
    "e1_ablation": lambda img, _ipfs: _run_e1_ablation(img),
    "e2_hetero": lambda img, _ipfs: _run_e2_hetero(img),
    "e3_rtt": lambda img, _ipfs: _run_e3_rtt(img),
    "e3_loss": lambda img, _ipfs: _run_e3_loss(img),
    "e4_tuning": lambda img, _ipfs: _run_e4_tuning(img),
    "e5_size": lambda img, _ipfs: _run_e5_size(img),
    "e6_dedup": lambda img, _ipfs: _run_e6_dedup(img),
    "e7_fault": lambda img, _ipfs: _run_e7_fault(img),
    "e8_kubo": lambda img, ipfs: _run_e8_kubo(img, ipfs),
}
DEFAULT_SUITES = ",".join(SUITES)
SUITES.update({
    "fixed_batch_control": lambda img, _ipfs: _run_fixed_batch_control(img),
    **{f"source_egress_{rate}": (lambda img, _ipfs, rate=rate: _run_source_egress(img, rate))
       for rate in (50, 100, 400)},
})


async def run_suites(names: list[str], image: str, ipfs_bin: str, manifest_path: Path, force: bool = False):
    manifest = _load_manifest(manifest_path)
    for name in names:
        if name not in SUITES:
            raise ValueError(f"未知实验组: {name}, 可选: {list(SUITES)}")
        if not force and name in manifest:
            print(f"[skip] {name} 已记录在 {manifest_path}", flush=True)
            continue
        print(f"========== 开始实验组: {name} ==========", flush=True)
        res = await SUITES[name](image, ipfs_bin)
        manifest[name] = res
        _save_manifest(manifest_path, manifest)
        print(f"========== 完成实验组: {name} ==========", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suites", default=DEFAULT_SUITES, help="逗号分隔的实验组名")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--ipfs", default=DEFAULT_IPFS)
    parser.add_argument("--manifest", type=Path, default=MANIFEST_PATH)
    parser.add_argument("--force", action="store_true", help="忽略已有记录强制重跑")
    args = parser.parse_args()
    names = [s.strip() for s in args.suites.split(",") if s.strip()]
    asyncio.run(run_suites(names, args.image, args.ipfs, args.manifest, force=args.force))


if __name__ == "__main__":
    main()
