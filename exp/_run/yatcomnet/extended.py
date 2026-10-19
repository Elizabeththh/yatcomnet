"""在 Prefect 中运行 BT、续传和掉源补充实验."""

import argparse
import asyncio
import os
from pathlib import Path
import signal

from prefect import flow
from prefect.artifacts import acreate_table_artifact
from _run import PROJECT_DIR
from .flows import new_output
from .plots import load_jsonl
from .suite import DEFAULT_IPFS

ROOT = PROJECT_DIR.parent


@flow(name="yatcomnet.extended")
async def extended(kind: str, repeat: int, image: str, ipfs_bin: str, bt_deps: str | None):
    out = new_output(f"extended-{kind}")
    print(f"实验目录 {out}", flush=True)
    scratch = out / "scratch"
    scratch.mkdir()
    command = [
        "docker", "run", "--rm", "--network", "none", "--cap-add", "NET_ADMIN", "--cap-add", "SYS_ADMIN",
        "--security-opt", "apparmor=unconfined", "-v", f"{ROOT}:{ROOT}:ro", "-v", f"{out}:{out}:rw",
        "-v", f"{ipfs_bin}:/opt/ycn-ipfs:ro", "-v", f"{scratch}:/ycn-work:rw", "-e", "TMPDIR=/ycn-work",
    ]
    if bt_deps:
        command += ["-v", f"{bt_deps}:/opt/ycn-bt:ro", "-e", "PYTHONPATH=/opt/ycn-bt"]
    command += [
        image, "python3", str(ROOT / "scripts" / "extended_bench.py"), kind,
        "--out", str(out / "data"), "--binary", str(ROOT / "bin" / "yatcomnet"),
        "--ipfs-bin", "/opt/ycn-ipfs", "--repeat", str(repeat),
    ]
    with (out / "process.log").open("wb") as log:
        proc = await asyncio.create_subprocess_exec(*command, cwd=ROOT, stdout=log, stderr=log)
        try:
            status = await proc.wait()
        finally:
            if proc.returncode is None:
                proc.send_signal(signal.SIGINT)
                await proc.wait()
    if status:
        raise RuntimeError(f"实验进程退出 {status}，见 {out / 'process.log'}")
    rows = load_jsonl(out / "data")
    expected = {"compare": 12, "resume": 9, "fault": 4}[kind] * repeat
    if len(rows) != expected:
        raise ValueError(f"轮数异常: {len(rows)}/{expected}")
    table = [{k: v for k, v in row.items() if not isinstance(v, (dict, list))} for row in rows]
    await acreate_table_artifact(table, key=f"ycn-extended-{kind}", description=str(out / "data"))
    return str(out / "data")


@flow(name="yatcomnet.extended-lan")
async def extended_lan(repeat: int):
    out = new_output("extended-lan")
    print(f"实验目录 {out}", flush=True)
    binary = out/"yatcomnet"
    command = ["python3", str(ROOT/"scripts"/"lan_bench.py"), "--binary", str(binary),
               "--out", str(out/"data"), "--repeat", str(repeat)]
    with (out/"process.log").open("wb") as log:
        build = await asyncio.create_subprocess_exec(
            "go", "build", "-trimpath", "-o", str(binary), "./cmd/yatcomnet",
            cwd=ROOT, stdout=log, stderr=log, env={**os.environ, "CGO_ENABLED": "0"},
        )
        if await build.wait():
            raise RuntimeError(f"静态构建失败，见 {out / 'process.log'}")
        proc = await asyncio.create_subprocess_exec(*command, cwd=ROOT, stdout=log, stderr=log)
        try:
            status = await proc.wait()
        finally:
            if proc.returncode is None:
                proc.send_signal(signal.SIGINT)
                try:
                    await asyncio.wait_for(proc.wait(), 35)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()
        if status:
            raise RuntimeError(f"真机实验退出 {proc.returncode}，见 {out / 'process.log'}")
    rows = load_jsonl(out/"data")
    if len(rows) != 3 * repeat:
        raise ValueError("真机运行轮数异常")
    table = [{k:v for k,v in row.items() if not isinstance(v, dict)} for row in rows]
    await acreate_table_artifact(table, key="ycn-extended-lan", description=str(out/"data"))
    return str(out/"data")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("compare", "resume", "fault", "lan"))
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--image", default="yatcomnet-bt:ubuntu24.04")
    parser.add_argument("--ipfs", type=Path, default=Path(DEFAULT_IPFS))
    parser.add_argument("--bt-deps", type=Path)
    args = parser.parse_args()
    if args.kind == "lan":
        asyncio.run(extended_lan(args.repeat))
    else:
        asyncio.run(extended(args.kind, args.repeat, args.image, str(args.ipfs.resolve()),
                             str(args.bt_deps.resolve()) if args.bt_deps else None))


if __name__ == "__main__":
    main()
