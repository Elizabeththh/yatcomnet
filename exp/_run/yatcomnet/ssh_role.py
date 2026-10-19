"""通过已有 SSH 别名执行实验角色, 实验信号仍由 Prefect 发布."""

import asyncio
import json
from pathlib import Path
import shlex


BOOTSTRAP = """
import asyncio
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

payload = json.load(sys.stdin)
os.environ["YATCOMNET_ROLE_API"] = payload["api"]
with TemporaryDirectory(prefix="yatcomnet-role-") as directory:
    package = Path(directory) / "yatcomnet_role"
    package.mkdir()
    for name, source in payload["files"].items():
        (package / name).write_text(source)
    sys.path.insert(0, directory)
    from yatcomnet_role.role import run_role
    asyncio.run(run_role(*payload["args"]))
"""


async def via_ssh(trial, name, hosts, origin, mode, size_mib, seed, timeout_s):
    parent = Path(__file__).parent
    data = json.dumps({
        "api": hosts[name]["prefect_api_url"],
        "files": {file: (parent / file).read_text() for file in ("role.py", "signals.py", "measure.py")},
        "args": [trial, name, hosts, origin, mode, size_mib, seed, timeout_s],
    }).encode()
    process = await asyncio.create_subprocess_exec(
        "ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
        "-o", "ConnectTimeout=5", "-o", "ServerAliveInterval=6", "-o", "ServerAliveCountMax=2",
        name, shlex.join(["python3", "-c", BOOTSTRAP]),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await process.communicate(data)
        if process.returncode:
            raise RuntimeError(f"{name} SSH 角色退出 ({process.returncode}): {stderr.decode(errors='replace')[-2000:]}")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
