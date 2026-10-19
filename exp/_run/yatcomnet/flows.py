"""YatComNet 的 Prefect 实验流程."""

import asyncio
import csv
from itertools import groupby
import ipaddress
import json
from pathlib import Path
import signal
from statistics import median
import time
from uuid import uuid4

from prefect.artifacts import acreate_table_artifact
from prefect.client.orchestration import get_client
from prefect.context import FlowRunContext
from prefect.deployments import arun_deployment
from prefect.states import Cancelling
from prefect.variables import Variable

from _run import PROJECT_DIR
from _run._exp import Deployment, Flows

from .measure import summarize
from .role import key, run_role
from .ssh_role import via_ssh

FLOWS = Flows("_run.yatcomnet.flows", "yatcomnet")
HOST_POOLS = {"a100": "a100", "mi100": "mi100"}
HOSTS = {"local", "bootcamp", *HOST_POOLS}
DEPLOYMENTS = {
    "endpoint": [Deployment(name=name, work_pool_name=pool, parameters={"name": name})
                 for name, pool in HOST_POOLS.items()],
    "distribute": [Deployment(name="default", work_pool_name="default")],
    "netem": [Deployment(name="default", work_pool_name="default")],
    "scenario": [Deployment(name="default", work_pool_name="default")],
}
MODES = ("http", "origin-only", "adaptive")
ROOT = PROJECT_DIR.parent


def validate_hosts(hosts: dict, origin: str) -> None:
    names = set(hosts)
    if len(names) < 2 or names - HOSTS or origin not in names:
        raise ValueError("hosts 至少选择两台 local、bootcamp、a100 或 mi100，origin 必须是其中之一")
    addresses = set()
    for name, host in hosts.items():
        if name == "bootcamp" and not host.get("ssh"):
            raise ValueError("bootcamp 使用 SSH 角色，请设置 ssh: true")
        if host.get("ssh") and (name == "local" or not host.get("prefect_api_url")):
            raise ValueError(f"{name} 的 SSH 角色需要可访问的 prefect_api_url")
        address = ipaddress.IPv4Address(host["address"])
        if address.is_unspecified or address.is_multicast or address.is_link_local or address.is_loopback:
            raise ValueError(f"{name} 需要可供其他机器直连的 IPv4")
        if address in addresses:
            raise ValueError("每台机器需要不同的数据面地址")
        addresses.add(address)
        if not 0 <= host.get("port", 0) <= 65534:
            raise ValueError(f"{name} 的 port 超出范围")
        if not all(Path(host[field]).is_absolute() for field in ("binary", "identity_dir")):
            raise ValueError(f"{name} 的文件路径必须是 worker 上的绝对路径")


def new_output(label: str) -> Path:
    context = FlowRunContext.get()
    run_id = context.flow_run.id if context else uuid4()
    out = PROJECT_DIR / "_running" / "yatcomnet" / f"{label}-{run_id}"
    out.mkdir(parents=True, exist_ok=False)
    return out


@FLOWS.wrap
async def endpoint(name: str, trial: str, hosts: dict, origin: str, mode: str,
                   size_mib: int, seed: int, timeout_s: int):
    await run_role(trial, name, hosts, origin, mode, size_mib, seed, timeout_s)


async def values(trial, names, runs, tasks=()):
    pending = set(names)
    output = {}
    while pending:
        pairs = await asyncio.gather(*(Variable.aget(key(trial, name)) for name in sorted(pending)))
        for name, value in zip(sorted(pending), pairs, strict=True):
            if value is not None:
                output[name] = value
                pending.remove(name)
        if pending:
            for task in tasks:
                if task.done():
                    task.result()
            if runs:
                async with get_client() as client:
                    current = await asyncio.gather(*(client.read_flow_run(run) for run in runs))
                for run in current:
                    if run.state and run.state.is_final() and not run.state.is_completed():
                        raise RuntimeError(f"{run.name} {run.state.name}: {run.state.message or ''}")
            await asyncio.sleep(.3)
    return output


async def cleanup(trial, hosts, runs, tasks=()):
    await Variable.aset(key(trial, "stop"), True, overwrite=True)
    if tasks:
        _, active = await asyncio.wait(tasks, timeout=5)
        for task in active:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if runs:
        async with get_client() as client:
            for cancel in (False, True):
                deadline = time.monotonic() + 8
                while True:
                    current = await asyncio.gather(*(client.read_flow_run(run) for run in runs))
                    active = [run for run in current if not run.state or not run.state.is_final()]
                    if not active or time.monotonic() >= deadline:
                        break
                    await asyncio.sleep(.3)
                if not active:
                    break
                if cancel:
                    raise RuntimeError("仍在等待远端停止: " + ", ".join(run.name for run in active))
                for run in active:
                    await client.set_flow_run_state(run.id, Cancelling(message="YatComNet trial ended"))
    fields = ["start", "stop", *(f"{name}-{stage}" for name in hosts
                                for stage in ("ready", "probe", "result"))]
    await asyncio.gather(*(Variable.aunset(key(trial, field)) for field in fields))


async def run_trial(hosts, origin, mode, size_mib, seed, timeout_s):
    trial = uuid4().hex
    runs = []
    tasks = []
    receivers = [name for name in hosts if name != origin]
    result = {"trial_id": trial, "origin": origin, "mode": mode, "size_mib": size_mib, "seed": seed}
    stage = "worker 调度"
    try:
        async with asyncio.timeout(timeout_s + 30):
            for name in hosts:
                if name == "local" or hosts[name].get("ssh"):
                    runner = run_role if name == "local" else via_ssh
                    args = trial, name, hosts, origin, mode, size_mib, seed, timeout_s
                    tasks.append(asyncio.create_task(runner(*args)))
                    continue
                run = await arun_deployment(
                    f"{endpoint.name}/{name}", timeout=0, flow_run_name=f"ycn-{name}-{trial[:8]}",
                    parameters={"name": name, "trial": trial, "hosts": hosts, "origin": origin,
                                "mode": mode, "size_mib": size_mib, "seed": seed, "timeout_s": timeout_s},
                )
                runs.append(run.id)
            stage = "TCP 探测"
            await values(trial, [f"{name}-probe" for name in receivers], runs, tasks)
            ready = await values(trial, [f"{name}-ready" for name in hosts], runs, tasks)
            addresses = {name: ready[f"{name}-ready"]["host"] for name in hosts}
            result["worker_hostnames"] = addresses
            if len(set(addresses.values())) != len(hosts):
                raise RuntimeError("实验节点上报了重复主机名，请核对 worker 与机器的映射")
            stage = "接收与校验"
            await Variable.aset(key(trial, "start"), time.time_ns() + 2_000_000_000)
            downloaded = await values(trial, [f"{name}-result" for name in receivers], runs, tasks)
            stage = "源端统计"
            await Variable.aset(key(trial, "stop"), True)
            source = (await values(trial, [f"{origin}-result"], runs, tasks))[f"{origin}-result"]
            rows = [downloaded[f"{name}-result"] for name in receivers]
            result.update(summarize(origin, source, rows), status="ok", receivers=rows)
            if mode == "origin-only" and result["peer_payload_bytes"] != 0:
                raise RuntimeError("仅源端组出现接收端互传")
    except Exception as error:
        result.update(status="failed", error=f"{stage} · {type(error).__name__}: {error}")
    finally:
        try:
            await cleanup(trial, hosts, runs, tasks)
        except Exception as error:
            result["cleanup_error"] = str(error)
        result["flow_run_ids"] = [str(run) for run in runs]
    return result


def export_summary(out, rows):
    fields = ("origin", "mode", "size_mib", "runs", "verified_runs", "median_source_payload_bytes",
              "median_source_payload_fraction", "median_peer_payload_bytes", "median_slowest_receiver_seconds")
    groups = groupby(sorted(rows, key=lambda row: (row["origin"], row["mode"], row["size_mib"])),
                     key=lambda row: (row["origin"], row["mode"], row["size_mib"]))
    with (out / "summary.csv").open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(fields)
        for (origin, mode, size_mib), group in groups:
            trials = list(group)
            verified = [row for row in trials if row["status"] == "ok"]
            writer.writerow([origin, mode, size_mib, len(trials), len(verified),
                             *(median(row[field.removeprefix("median_")] for row in verified)
                               if verified else "" for field in fields[5:])])


@FLOWS.wrap
async def distribute(hosts: dict, origin: str = "bootcamp", size_mib: int = 128,
                     repeat: int = 3, modes: list[str] | None = None, timeout_s: int = 300,
                     seed: int = 20261202):
    """跨主机运行 HTTP, 仅源端供给和接收端协作的对照."""
    validate_hosts(hosts, origin)
    modes = list(MODES) if modes is None else modes
    if not modes or set(modes) - set(MODES) or len(set(modes)) != len(modes):
        raise ValueError(f"modes 使用 {MODES} 中的不同方案")
    if min(size_mib, repeat, timeout_s) < 1:
        raise ValueError("size_mib、repeat 和 timeout_s 必须为正")
    out = new_output("cluster")
    print(f"实验输出目录: {out}")
    rows = []
    with (out / "trials.jsonl").open("w") as output:
        for index in range(repeat):
            start = index % len(modes)
            for mode in modes[start:] + modes[:start]:
                row = await run_trial(hosts, origin, mode, size_mib, seed + index, timeout_s)
                row["repeat"] = index + 1
                rows.append(row)
                output.write(json.dumps(row, ensure_ascii=False) + "\n")
                output.flush()
                print(f"第 {index + 1} 轮 {mode}: {row['status']}")
    export_summary(out, rows)
    table = [{k: v for k, v in row.items() if not isinstance(v, (dict, list))} for row in rows]
    await acreate_table_artifact(table, key=f"ycn-{out.name}", description=str(out))
    if any(row["status"] != "ok" or "cleanup_error" in row for row in rows):
        raise RuntimeError(f"部分实验失败，记录见 {out}")


@FLOWS.wrap
async def netem(nodes: list[int] | None = None, rtt_ms: list[int] | None = None,
                modes: list[str] | None = None, size_mib: int = 32, repeat: int = 3,
                rate_mbit: int = 100, slow_mbit: int = 25, loss_pct: float = 0.02,
                piece_size: int = 1 << 20, pipeline: int = 256, max_batch: int = 16,
                peers: int = 8, seed: int = 12345, debug_ycn: bool = False,
                timeout_s: int = 360, simulate: bool = True, binary: str | None = None,
                container_image: str | None = None, label: str | None = None,
                source_rate_mbit: int | None = None) -> str:
    """复用现有基准脚本, 将单机网络仿真与参数调优纳入 Prefect."""
    defaults = ([1, 10, 50], [50], ["http", "adaptive"])
    nodes = defaults[0] if nodes is None else nodes
    rtt_ms = defaults[1] if rtt_ms is None else rtt_ms
    modes = defaults[2] if modes is None else modes
    if not nodes or not modes or (simulate and not rtt_ms):
        raise ValueError("实验矩阵不能为空")
    run_label = label or ("netem" if simulate else "loopback")
    out = new_output(run_label)
    target = out / "data"
    print(f"实验输出目录: {out}")
    command = [
        "python3", str(ROOT / "scripts" / "benchmark.py"), "--out", str(target),
        "--binary", binary or str(ROOT / "bin" / "yatcomnet"),
        "--nodes", ",".join(map(str, nodes)), "--rtt-ms", ",".join(map(str, rtt_ms)),
        "--modes", ",".join(modes), "--size-mib", str(size_mib), "--repeat", str(repeat),
        "--rate-mbit", str(rate_mbit), "--slow-mbit", str(slow_mbit), "--loss-pct", str(loss_pct),
        "--piece-size", str(piece_size), "--pipeline", str(pipeline), "--max-batch", str(max_batch),
        "--peers", str(peers), "--seed", str(seed), "--timeout", str(timeout_s),
    ]
    if simulate:
        command.append("--netem")
    if source_rate_mbit is not None:
        command.extend(["--source-rate-mbit", str(source_rate_mbit)])
    if debug_ycn:
        command.append("--debug-ycn")
    if container_image:
        scratch = out / "scratch"
        scratch.mkdir()
        command = [
            "docker", "run", "--rm", "--network", "none", "--cap-add", "NET_ADMIN",
            "--cap-add", "SYS_ADMIN", "--security-opt", "apparmor=unconfined",
            "-v", f"{ROOT}:{ROOT}:ro", "-v", f"{out}:{out}:rw",
            "-e", f"TMPDIR={scratch}", container_image, *command,
        ]
    with (out / "process.log").open("wb") as log:
        process = await asyncio.create_subprocess_exec(
            *command, cwd=ROOT, stdout=log, stderr=asyncio.subprocess.STDOUT
        )
        try:
            code = await process.wait()
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGINT)
                await process.wait()
    raw = target / "trials.jsonl"
    if raw.exists():
        rows = [json.loads(line) for line in raw.read_text().splitlines()]
        table = [{k: v for k, v in row.items() if k not in {"receivers", "completion_seconds", "batch_events"}}
                 for row in rows]
        if table:
            await acreate_table_artifact(table, key=f"ycn-{out.name}", description=str(target))
    if code:
        raise RuntimeError(f"基准脚本退出 {code}，见 {out / 'process.log'}")
    return str(target)


@FLOWS.wrap
async def scenario(kind: str, nodes: int = 10, kubo_nodes: list[int] | None = None,
                   rtt_ms: float = 50.0, size_mib: int = 32, repeat: int = 3,
                   rate_mbit: int = 100, slow_mbit: int = 25, loss_pct: float = 0.02,
                   piece_size: int = 1 << 20, mutation_pcts: list[int] | None = None,
                   dup_pcts: list[int] | None = None, seed: int = 202612,
                   timeout_s: int = 240, simulate: bool = True, binary: str | None = None,
                   ipfs_binary: str | None = None, container_image: str | None = None,
                   label: str | None = None) -> str:
    """运行扩展场景实验 (dedup / fault / kubo) 并产出 Prefect Artifact."""
    if kind not in {"dedup", "fault", "kubo"}:
        raise ValueError("kind 必须为 dedup, fault 或 kubo")
    out = new_output(label or f"scenario-{kind}")
    target = out / "data"
    print(f"实验输出目录: {out}")
    container_ipfs = "/usr/local/bin/ipfs" if (container_image and ipfs_binary) else (ipfs_binary or "ipfs")
    command = [
        "python3", str(ROOT / "scripts" / "scenarios.py"), kind,
        "--out", str(target),
        "--binary", binary or str(ROOT / "bin" / "yatcomnet"),
        "--ipfs-binary", container_ipfs,
        "--nodes", str(nodes),
        "--kubo-nodes", ",".join(map(str, kubo_nodes or [1, 5, 10])),
        "--rtt-ms", str(rtt_ms), "--size-mib", str(size_mib), "--repeat", str(repeat),
        "--rate-mbit", str(rate_mbit), "--slow-mbit", str(slow_mbit), "--loss-pct", str(loss_pct),
        "--piece-size", str(piece_size),
        "--mutation-pcts", ",".join(map(str, mutation_pcts if mutation_pcts is not None else [0, 10, 25, 50, 100])),
        "--dup-pcts", ",".join(map(str, dup_pcts if dup_pcts is not None else [0, 25, 50, 75])),
        "--seed", str(seed), "--timeout", str(timeout_s),
    ]
    if simulate:
        command.append("--netem")
    if container_image:
        scratch = out / "scratch"
        scratch.mkdir()
        mounts = ["-v", f"{ROOT}:{ROOT}:ro", "-v", f"{out}:{out}:rw"]
        if ipfs_binary:
            mounts.extend(["-v", f"{ipfs_binary}:/usr/local/bin/ipfs:ro"])
        command = [
            "docker", "run", "--rm", "--network", "none", "--cap-add", "NET_ADMIN",
            "--cap-add", "SYS_ADMIN", "--security-opt", "apparmor=unconfined",
            *mounts, "-e", f"TMPDIR={scratch}", container_image, *command,
        ]
    with (out / "process.log").open("wb") as log:
        process = await asyncio.create_subprocess_exec(
            *command, cwd=ROOT, stdout=log, stderr=asyncio.subprocess.STDOUT
        )
        try:
            code = await process.wait()
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGINT)
                await process.wait()
    raw = target / "trials.jsonl"
    if raw.exists():
        rows = [json.loads(line) for line in raw.read_text().splitlines() if line.strip()]
        if rows:
            await acreate_table_artifact(rows, key=f"ycn-{out.name}", description=str(target))
    sec = target / "security_checks.json"
    if sec.exists():
        checks = json.loads(sec.read_text())
        if checks:
            await acreate_table_artifact(checks, key=f"ycn-{out.name}-sec", description=str(sec))
    if code:
        raise RuntimeError(f"场景脚本退出 {code}，见 {out / 'process.log'}")
    return str(target)
