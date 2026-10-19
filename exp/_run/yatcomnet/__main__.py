"""通过 _run 注册与提交 YatComNet 实验."""

import argparse
import asyncio
import json
from pathlib import Path
import sys

from _run._exp import run_flow

from .flows import DEPLOYMENTS, FLOWS, distribute, netem, scenario
from .plots import DEFAULT_MANIFEST, DEFAULT_OUT, generate_all
from .suite import DEFAULT_IMAGE, DEFAULT_IPFS, DEFAULT_SUITES, run_suites


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["deploy", "distribute", "netem", "scenario", "suite", "plot"])
    parser.add_argument("--params", type=Path, help="Prefect 参数 JSON")
    parser.add_argument("--debug", action="store_true", help="在当前进程执行控制 Flow")
    parser.add_argument("--suites", default=DEFAULT_SUITES, help="suite 模式执行的实验组 (逗号分隔)")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST, help="实验结果清单路径")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="plot 模式输出目录")
    parser.add_argument("--force", action="store_true", help="suite 模式强制重跑已完成组")
    args = parser.parse_args()
    if args.action == "deploy":
        if args.params or args.debug:
            parser.error("deploy 不接受 --params 或 --debug")
        asyncio.run(FLOWS.deploy_all(DEPLOYMENTS))
        return
    if args.action == "suite":
        names = [s.strip() for s in args.suites.split(",") if s.strip()]
        asyncio.run(run_suites(names, DEFAULT_IMAGE, DEFAULT_IPFS, args.manifest, force=args.force))
        return
    if args.action == "plot":
        generate_all(args.manifest, args.out)
        return
    params = json.loads(args.params.read_text()) if args.params else {}
    if not isinstance(params, dict):
        parser.error("参数 JSON 必须为对象")
    if args.action == "distribute" and "hosts" not in params:
        parser.error("distribute 需要 --params 和 hosts")
    if args.action == "scenario" and "kind" not in params:
        parser.error("scenario 需要 --params 和 kind")
    flow = {"distribute": distribute, "netem": netem, "scenario": scenario}[args.action]
    sys.argv[1:] = ["default", *(["--debug"] if args.debug else [])]
    run_flow(FLOWS, flow, DEPLOYMENTS[args.action], **params)


if __name__ == "__main__":
    main()
