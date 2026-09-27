#!/usr/bin/env python3
"""三台物理机分发对照: 源端经 SSH 接入, 接收端直接互联."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
import io
import json
from pathlib import Path
import selectors
import shlex
import subprocess
import sys
import tarfile
import tempfile
import time

SSH = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=20",
       "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"]
MODES = ("http", "origin-only", "adaptive")
TRANSPORT = "source-ssh-receivers-direct"
MIB = 1 << 20

SERVICE = """
import json, socket, subprocess, sys, time

args, port = json.loads(sys.argv[1]), int(sys.argv[2])
http = port != 0
proc = subprocess.Popen(args,stdout=subprocess.DEVNULL if http else subprocess.PIPE,text=True)
try:
 if http:
  deadline=time.monotonic()+10
  while time.monotonic() < deadline:
   if proc.poll() is not None: raise RuntimeError("HTTP service stopped")
   try:
    with socket.create_connection(("127.0.0.1",port),.5): break
   except OSError: time.sleep(.03)
  else: raise TimeoutError("HTTP service not ready")
  print("{}",flush=True)
 else:
  line=proc.stdout.readline()
  if not line: raise RuntimeError("service stopped")
  print(line.strip(),flush=True)
 sys.stdin.buffer.read()
finally:
 if proc.poll() is None: proc.terminate()
 try: proc.wait(timeout=5)
 except subprocess.TimeoutExpired: proc.kill(); proc.wait()
"""

RECEIVER = """
import hashlib, json, subprocess, sys, time

args, output, expected, mode = json.loads(sys.argv[1])
print("{}",flush=True)
if not sys.stdin.readline(): sys.exit()
start=time.monotonic()
proc=subprocess.Popen(args,stdout=subprocess.PIPE,text=True)
try:
 line=proc.stdout.readline()
 if mode == "http":
  if proc.wait(timeout=8) != 0: raise RuntimeError("curl failed")
  stats={}
 else:
  stats=json.loads(line)["transfer"]
 with open(output,"rb") as stream:
  sha=hashlib.sha256()
  for chunk in iter(lambda: stream.read(1<<20), b""): sha.update(chunk)
 if sha.hexdigest()!=expected: raise RuntimeError("SHA-256 mismatch")
 print(json.dumps(dict(seconds=time.monotonic()-start,sha256=expected,transfer=stats)),flush=True)
 sys.stdin.buffer.read()
finally:
 if proc.poll() is None: proc.terminate()
 try: proc.wait(timeout=5)
 except subprocess.TimeoutExpired: proc.kill(); proc.wait()
"""


def forward(flag, port):
    return [flag, f"127.0.0.1:{port}:127.0.0.1:{port}"]


def stop(process):
    if process.stdin and not process.stdin.closed:
        with suppress(BrokenPipeError):
            process.stdin.close()
    try:
        process.wait(timeout=7)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class Host:
    def __init__(self, name, command, root, address="127.0.0.1"):
        self.name, self.command, self.root = name, command, Path(root)
        self.binary = self.root / "yatcomnet"
        self.identity = self.root / "identity"
        self.address = address

    def args(self, *args):
        return [*self.command, shlex.join(map(str, args))] if self.command else list(map(str, args))

    def run(self, *args, data=None, timeout=60):
        proc = subprocess.run(self.args(*args), check=True, input=data, stdout=subprocess.PIPE, timeout=timeout)
        return proc.stdout.decode().strip()

    def stage(self, binary, identity):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w") as archive:
            archive.add(binary, "yatcomnet")
            archive.add(identity, "identity")
        self.run("tar", "-xf", "-", "-C", self.root, data=buffer.getvalue())

    def begin(self, scope, log, code, *args):
        proc = subprocess.Popen(self.args("python3", "-u", "-c", code, *args),
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
        scope.callback(stop, proc)
        return proc


def read(process, timeout=120):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        if not selector.select(timeout):
            raise TimeoutError("等待远端运行结果超时")
        line = process.stdout.readline()
    if not line:
        raise RuntimeError(f"实验进程退出 ({process.poll()})")
    return json.loads(line)


def ssh_master(stack, node, workspace, log, options=()):
    sock = workspace / f"{node}.sock"
    for attempt in range(5):
        proc = subprocess.Popen([*SSH, "-o", "ExitOnForwardFailure=yes", "-M", "-S", str(sock), "-N",
                                 *options, node], stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        until = time.monotonic() + 28
        while time.monotonic() < until and proc.poll() is None:
            if sock.exists():
                check = subprocess.run([*SSH, "-S", str(sock), "-O", "check", node],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=4)
                if check.returncode == 0:
                    stack.callback(stop_master, proc)
                    return sock
            time.sleep(.18)
        stop_master(proc)
        if attempt < 4:
            time.sleep(attempt + 1)
    raise RuntimeError(f"SSH 转发启动失败: {node}")


def stop_master(process):
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=8)


def via(sock, alias):
    return ["-o", "ProxyCommand=" + shlex.join([*SSH, "-S", str(sock), "-W", "%h:%p", alias])]


def ssh_host(stack, node, address, workspace, remote_ports, proxy, log):
    options = [*proxy]
    for port in remote_ports:
        options += forward("-R", port)
    sock = ssh_master(stack, node, workspace, log, options)
    command = [*SSH, "-o", "ControlMaster=no", "-S", str(sock), node]
    root = subprocess.check_output([*command, "mktemp -d /tmp/ycn-lan.XXXXXXXX"], timeout=15).decode().strip()
    host = Host(node, command, root, address)
    stack.callback(host.run, "rm", "-rf", root)
    return host


def transfer(host, scope, log, mode, url, task, digest, port, source):
    output = host.root / "received"
    if mode == "http":
        args = ["curl", "-fsS", "--max-time", "100", "--noproxy", "*", "-o", output, url]
    else:
        args = [host.binary, "fetch", "-identity", host.identity, "-tracker", url, "-id", task,
                "-host", host.address, "-listen", f"{host.address}:{port}", "-store", host.root/"cache",
                "-out", output, "-keep-seeding", "-timeout", "100s"]
        if mode == "origin-only":
            args += ["-source", source]
    return host.begin(scope, log, RECEIVER, json.dumps([list(map(str, args)), str(output), digest, mode]))


def run_trial(origin, receivers, control, auth, ports, size, repeat, mode, log):
    tracker_port, source_port, a100_port, mi100_port = ports
    for host in (origin, *receivers):
        host.run("rm", "-rf", host.root/"cache", host.root/"received")
    tracker_dir = control.root / f"tracker-{repeat}-{mode}"
    dataset = origin.root / "dataset" / "dataset.bin"
    dataset.parent.mkdir(exist_ok=True)
    generate = "import random,sys; r=random.Random(int(sys.argv[2])); open(sys.argv[1],'wb').write(r.randbytes(int(sys.argv[3])))"
    origin.run("python3", "-c", generate, dataset, 60400+repeat, size)
    expected = origin.run("sha256sum", dataset).split()[0]
    url = f"https://127.0.0.1:{tracker_port}"
    with ExitStack() as scope:
        if mode == "http":
            args = ["python3", "-m", "http.server", str(source_port), "--bind", "127.0.0.1",
                    "--directory", str(dataset.parent)]
            pub = origin.begin(scope, log, SERVICE, json.dumps(args), source_port)
            read(pub)
            read_url = f"http://127.0.0.1:{source_port}/dataset.bin"
            task = ""
        else:
            args = [control.binary, "tracker", "-identity", auth/"tracker",
                    "-listen", f"127.0.0.1:{tracker_port}", "-data", tracker_dir]
            track = control.begin(scope, log, SERVICE, json.dumps(list(map(str, args))), 0)
            read(track)
            args = [origin.binary, "publish", "-identity", origin.identity, "-tracker", url,
                    "-host", "127.0.0.1", "-listen", f"127.0.0.1:{source_port}", "-file", dataset,
                    "-store", origin.root/"cache", "-piece-size", 262144]
            pub = origin.begin(scope, log, SERVICE, json.dumps(list(map(str, args))), 0)
            task = read(pub)["id"]
            read_url = url
        clients = [transfer(h, scope, log, mode, read_url, task, expected, p, origin.name)
                   for h, p in zip(receivers, (a100_port, mi100_port), strict=True)]
        for client in clients:
            read(client)
        start = time.monotonic()
        for client in clients:
            client.stdin.write(b"go\n")
            client.stdin.flush()
        with ThreadPoolExecutor(max_workers=len(clients)) as pool:
            rows = list(pool.map(read, clients))
        wall = time.monotonic() - start
        sources = {}
        for host, row in zip(receivers, rows, strict=True):
            sources[host.name] = row["transfer"]["sources"] if mode != "http" else {origin.name: size}
            if sum(sources[host.name].values()) != size:
                raise ValueError(f"接收端供给量不完整: {host.name}")
        if mode == "origin-only" and any(set(items) != {origin.name} for items in sources.values()):
            raise ValueError("仅源端出现其他供给")
        return {"kind": "lan", "trial": repeat, "mode": mode, "sha256": expected, "size_bytes": size,
                "transport": TRANSPORT, "receiver_info": dict(zip((h.name for h in receivers), rows, strict=True)),
                "sources": sources, "source_payload_bytes": sum(r.get(origin.name, 0) for r in sources.values()),
                "peer_payload_bytes": sum(sum(value for name, value in r.items() if name != origin.name)
                                          for r in sources.values()),
                "makespan_seconds": round(max(r["seconds"] for r in rows), 6),
                "controller_elapsed_seconds": round(wall, 6), "verified_receivers": len(rows)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--a100-address", default="172.16.33.74")
    parser.add_argument("--mi100-address", default="172.16.33.73")
    parser.add_argument("--size-mib", type=int, default=32)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=39481)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    ports = tuple(range(args.base_port, args.base_port + 4))
    tracker_port, source_port, _, _ = ports
    with tempfile.TemporaryDirectory(prefix="ycn-lan-") as tmp, (args.out/"lan.log").open("wb") as log, ExitStack() as stack:
        root = Path(tmp)
        auth = root / "authority"
        binary = args.binary.resolve()
        control = Host("local", [], root)
        control.binary = binary
        control.identity = auth/"local"
        control.run(binary, "network", "init", "-authority", auth)
        addresses = {"tracker": "127.0.0.1", "local": "127.0.0.1",
                     "a100": args.a100_address, "mi100": args.mi100_address}
        for name, address in addresses.items():
            control.run(binary, "network", "issue", "-authority", auth, "-name", name,
                        "-hosts", address, "-out", auth/name)
        origin = control
        outer = ssh_master(stack, "jump_nsccgz", root, log)
        inner = ssh_master(stack, "jump", root, log, via(outer, "jump_nsccgz"))
        proxies = {"a100": via(inner, "jump"), "mi100": via(outer, "jump_nsccgz")}
        receivers = [ssh_host(stack, name, addresses[name], root, (tracker_port, source_port), proxies[name], log)
                     for name in ("a100", "mi100")]
        hosts = [origin, *receivers]
        names = {h.name: h.run("hostname", "-s") for h in hosts}
        if len(set(names.values())) != 3:
            raise ValueError("未发现三台不同的物理主机")
        for host in receivers:
            host.stage(binary, auth/host.name)
        (args.out/"topology.json").write_text(json.dumps({"physical_hosts": names, "source": origin.name,
                                                         "receivers": [host.name for host in receivers],
                                                         "receiver_data_addresses": {host.name: host.address for host in receivers},
                                                         "transport": TRANSPORT}, indent=2)+"\n")
        with (args.out/"trials.jsonl").open("w") as stream:
            for repeat in range(1, args.repeat+1):
                index = (repeat-1) % len(MODES)
                for mode in MODES[index:]+MODES[:index]:
                    print("lan", repeat, mode, flush=True)
                    row = run_trial(origin, receivers, control, auth, ports, args.size_mib*MIB,
                                    repeat, mode, log)
                    stream.write(json.dumps(row)+"\n")
                    stream.flush()


if __name__ == "__main__":
    main()
