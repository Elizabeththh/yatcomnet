#!/usr/bin/env python3
"""Run isolated one-to-many HTTP, SCP and YatComNet experiments."""
import argparse
import concurrent.futures
import csv
import getpass
import hashlib
import json
import os
from pathlib import Path
import random
import resource
import secrets
import shutil
import subprocess
import tempfile
import time

FIXED_BATCHES = {"fixed": 1, "fixed-4": 4, "fixed-16": 16}
P2P_MODES = {"adaptive", "origin-only", *FIXED_BATCHES}


def run(*command):
    return subprocess.run(command, check=True, text=True, capture_output=True).stdout


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class Topology:
    def __init__(self, args, receivers, rtt):
        self.args = args
        self.rtt = rtt
        self.count = receivers + 2
        self.tag = "yt" + secrets.token_hex(3)
        self.namespaces = []

    def host(self, index):
        return f"10.203.0.{index + 10}" if self.args.netem else "127.0.0.1"

    def cmd(self, index, *command):
        if self.args.netem:
            return ("ip", "netns", "exec", self.namespaces[index], *command)
        return command

    def setup(self):
        if not self.args.netem:
            return
        run("ip", "link", "add", self.tag, "type", "bridge")
        self.bridge_created = True
        run("ip", "link", "set", self.tag, "up")
        for i in range(self.count):
            ns, host_iface = f"{self.tag}-{i}", f"{self.tag}v{i}"
            run("ip", "netns", "add", ns)
            self.namespaces.append(ns)
            run("ip", "link", "add", host_iface, "type", "veth", "peer", "name", "eth0", "netns", ns)
            run("ip", "link", "set", host_iface, "master", self.tag)
            run("ip", "link", "set", host_iface, "up")
            run(*self.cmd(i, "ip", "link", "set", "lo", "up"))
            run(*self.cmd(i, "ip", "link", "set", "eth0", "up"))
            run(*self.cmd(i, "ip", "addr", "add", self.host(i) + "/24", "dev", "eth0"))
            rate = self.rate(i)
            run(*self.cmd(i, "tc", "qdisc", "add", "dev", "eth0", "root", "netem",
                "limit", "10000", "delay", f"{self.rtt / 2}ms", "loss", f"{self.args.loss_pct}%",
                "rate", f"{rate}mbit"))
        # No default routes are installed. The bridge has no host-side IP.
        run(*self.cmd(1, "ping", "-c", "3", "-W", "3", self.host(2)))

    def rate(self, i):
        if i == 1 and (source_rate := getattr(self.args, "source_rate_mbit", None)):
            return source_rate
        if i >= 2 and i % 2 == 0 and self.args.slow_mbit:
            return self.args.slow_mbit
        return self.args.rate_mbit

    def tx(self):
        if not self.args.netem:
            return None
        return int(run(*self.cmd(1, "cat", "/sys/class/net/eth0/statistics/tx_bytes")))

    def close(self):
        for ns in reversed(self.namespaces):
            subprocess.run(("ip", "netns", "del", ns), check=False, capture_output=True)
        if getattr(self, "bridge_created", False):
            subprocess.run(("ip", "link", "del", self.tag), check=False, capture_output=True)


class Trial:
    def __init__(self, topo, args, work, log, mode, count):
        self.topo, self.args, self.work, self.log = topo, args, work, log
        self.mode, self.count = mode, count
        self.tracker = f"https://{topo.host(0)}:{args.port}"
        self.processes = []
        self.origin = self.work / "dataset.bin"

    def yat(self, index, *args):
        return self.topo.cmd(index, str(self.args.binary), *map(str, args))

    def start(self, *command, stdout=subprocess.PIPE, stderr=None, env=None):
        process = subprocess.Popen(
            command, stdout=stdout, stderr=self.log if stderr is None else stderr,
            text=True, env=env,
        )
        self.processes.append(process)
        return process

    def read_ready(self, process):
        import selectors
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            if not selector.select(self.args.timeout):
                raise TimeoutError(f"process did not become ready: {process.args}")
            line = process.stdout.readline()
        if not line:
            raise RuntimeError(f"process exited before readiness: {process.args}")
        return json.loads(line)

    def bounded_run(self, *command):
        return subprocess.run(command, check=True, text=True, stderr=self.log,
                              stdout=subprocess.PIPE, timeout=self.args.timeout).stdout

    def ready_tcp(self, command, process):
        deadline = time.monotonic() + min(self.args.timeout, 15)
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"server exited early with code {process.returncode}")
            probe = subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   timeout=3, check=False)
            if probe.returncode == 0:
                return
            time.sleep(.1)
        raise TimeoutError(f"server unavailable: {process.args}")

    def p2p(self):
        auth = self.work / "authority"
        self.bounded_run(*self.yat(0, "network", "init", "-authority", auth))
        for i in range(self.count + 2):
            self.bounded_run(*self.yat(0, "network", "issue", "-authority", auth,
                "-name", "tracker" if i == 0 else f"node-{i}", "-hosts", self.topo.host(i), "-out", self.work / f"id-{i}"))
        self.read_ready(self.start(*self.yat(0, "tracker", "-identity", self.work / "id-0",
            "-listen", f"{self.topo.host(0)}:{self.args.port}", "-data", self.work / "tracker")))
        publish = self.read_ready(self.start(*self.yat(1, "publish", "-identity", self.work / "id-1",
            "-tracker", self.tracker, "-host", self.topo.host(1), "-listen", f"{self.topo.host(1)}:0",
            "-store", self.work / "origin-cache", "-file", self.origin, "-piece-size", self.args.piece_size)))
        self.task_id = publish["id"]
        fixed_batch = FIXED_BATCHES.get(self.mode)
        fetch_mode = "fixed" if fixed_batch is not None else "adaptive"
        batch_flags = ("-fixed-batch", fixed_batch) if fixed_batch is not None else ()
        only_source = ("-source", "node-1") if self.mode == "origin-only" else ()
        commands = []
        for i in range(2, self.count + 2):
            commands.append(self.yat(i, "fetch", "-identity", self.work / f"id-{i}",
                "-tracker", self.tracker, "-id", self.task_id, "-host", self.topo.host(i),
                "-listen", f"{self.topo.host(i)}:0", "-store", self.work / f"cache-{i}",
                "-out", self.output(i), "-mode", fetch_mode, *only_source, *batch_flags,
                "-peers", self.args.peers, "-pipeline", self.args.pipeline, "-max-batch", self.args.max_batch,
                "-timeout", f"{self.args.timeout}s", "-keep-seeding"))
        return commands

    def output(self, i):
        return self.work / f"output-{i}"

    def http(self):
        host, port = self.topo.host(1), self.args.port
        process = self.start(*self.topo.cmd(1, "python3", "-m", "http.server", str(port),
            "--bind", host, "--directory", str(self.work)), stdout=subprocess.DEVNULL)
        url = f"http://{host}:{port}/{self.origin.name}"
        self.ready_tcp(self.topo.cmd(2, "curl", "-fsSI", "--noproxy", "*", "--max-time", "2", url), process)
        return [self.topo.cmd(i, "curl", "-fsS", "--noproxy", "*", "--max-time", str(self.args.timeout),
                             "-o", str(self.output(i)), url) for i in range(2, self.count + 2)]

    def scp(self):
        host, port = self.topo.host(1), self.args.port
        hostkey, clientkey = self.work / "ssh-host", self.work / "ssh-client"
        for key in (hostkey, clientkey):
            run("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key))
        authorized = clientkey.with_suffix(".pub")
        host_public = hostkey.with_suffix(".pub").read_text().strip()
        known_hosts = self.work / "known-hosts"
        known_hosts.write_text(f"[{host}]:{port} {host_public}\n")
        user = getpass.getuser()
        cfg = self.work / "sshd.conf"
        cfg.write_text(f"""Port {port}
ListenAddress {host}
HostKey {hostkey}
PidFile {self.work / 'sshd.pid'}
AuthorizedKeysFile {authorized}
StrictModes no
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin prohibit-password
AllowUsers {user}
MaxStartups 128
UsePAM yes
Subsystem sftp internal-sftp
""")
        process = self.start(*self.topo.cmd(1, shutil.which("sshd"), "-D", "-e", "-f", str(cfg)),
                             stdout=subprocess.DEVNULL)
        self.ready_tcp(self.topo.cmd(2, "ssh-keyscan", "-T", "2", "-p", str(port), host), process)
        options = ("-F", "/dev/null", "-i", str(clientkey), "-o", "BatchMode=yes",
                   "-o", "IdentitiesOnly=yes", "-o", f"UserKnownHostsFile={known_hosts}",
                   "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=8")
        return [self.topo.cmd(i, "scp", "-q", "-P", str(port), *options,
                              f"{user}@{host}:{self.origin}", str(self.output(i)))
                for i in range(2, self.count + 2)]

    def p2p_source(self):
        status = json.loads(self.bounded_run(*self.yat(0, "status", "-identity", self.work / "id-0",
            "-tracker", self.tracker, "-id", self.task_id)))
        return next(p["uploaded_bytes"] for p in status["peers"] if p["name"] == "node-1")

    def execute(self):
        p2p_modes = P2P_MODES
        if self.mode in p2p_modes:
            commands = self.p2p()
        else:
            commands = getattr(self, self.mode)()
        initial_tx = self.topo.tx()
        start = time.monotonic()
        env = None
        stderr_paths = []
        if self.mode in p2p_modes and self.args.debug_ycn:
            env = {**os.environ, "YATCOMNET_DEBUG": "1"}
        receivers = []
        stderr_handles = []
        for idx, command in enumerate(commands):
            if env is not None:
                err_path = self.work / f"debug-{idx + 2}.log"
                stderr_paths.append((f"node-{idx + 2}", err_path))
                handle = err_path.open("w")
                stderr_handles.append(handle)
                receivers.append(self.start(*command, stderr=handle, env=env))
            else:
                receivers.append(self.start(*command))

        def finish(process):
            if self.mode in p2p_modes:
                result = self.read_ready(process)
            else:
                process.communicate(timeout=self.args.timeout + 4)
                if process.returncode != 0:
                    raise RuntimeError(f"{self.mode} receiver exited {process.returncode}")
                result = None
            return time.monotonic() - start, result

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=self.count) as executor:
                completed = list(executor.map(finish, receivers))
        finally:
            for handle in stderr_handles:
                handle.close()
        final_tx = self.topo.tx()
        source_payload = self.origin.stat().st_size * self.count
        if self.mode in p2p_modes:
            # Allow the source's next heartbeat to include its final payload bytes.
            time.sleep(2)
            source_payload = self.p2p_source()
        expected = digest(self.origin)
        for i in range(2, self.count + 2):
            if digest(self.output(i)) != expected:
                raise RuntimeError(f"receiver {i} SHA-256 mismatch")
        payload = {
            "completion_seconds": [round(seconds, 6) for seconds, _ in completed],
            "receivers": [details for _, details in completed],
            "source_payload_bytes": source_payload,
            "source_tx_bytes": final_tx - initial_tx if initial_tx is not None else None,
            "sha256": expected,
        }
        if stderr_paths:
            batches = []
            for receiver_name, err_path in stderr_paths:
                for line in err_path.read_text(errors="replace").splitlines():
                    if '"batch complete"' not in line:
                        continue
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    batches.append({
                        "receiver": receiver_name,
                        "peer": entry.get("peer"),
                        "pieces": entry.get("pieces"),
                        "bytes": entry.get("bytes"),
                        "estimated_bps": round(float(entry.get("estimated_bytes_per_second", 0.0)), 1),
                    })
            payload["batch_events"] = batches
        return payload

    def stop(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
        for process in self.processes:
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            if process.stdout:
                process.stdout.close()


def parse():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=lambda x: Path(x).resolve(), default=Path("bin/yatcomnet").resolve())
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--nodes", default="1,10,50", help="comma-separated receiver counts")
    parser.add_argument("--rtt-ms", default="50,100", help="comma-separated RTT values in NetEm mode")
    parser.add_argument("--modes", default="http,fixed,adaptive")
    parser.add_argument("--size-mib", type=int, default=64)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--seed", type=int, default=12345, help="base seed for reproducible data")
    parser.add_argument("--netem", action="store_true")
    parser.add_argument("--rate-mbit", type=int, default=1000)
    parser.add_argument("--source-rate-mbit", type=int, help="override the source egress rate only")
    parser.add_argument("--slow-mbit", type=int, default=0, help="egress rate for alternating receiver nodes")
    parser.add_argument("--loss-pct", type=float, default=0.0, help="per-direction NetEm loss rate")
    parser.add_argument("--port", type=int, default=19443)
    parser.add_argument("--piece-size", type=int, default=1 << 20)
    parser.add_argument("--pipeline", type=int, default=256)
    parser.add_argument("--max-batch", type=int, default=16)
    parser.add_argument("--peers", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--debug-ycn", action="store_true", help="capture YATCOMNET_DEBUG=1 adaptive batch events")
    args = parser.parse_args()
    args.nodes = [int(i) for i in args.nodes.split(",")]
    args.rtt_ms = [float(i) for i in args.rtt_ms.split(",")] if args.netem else [0.0]
    args.modes = args.modes.split(",")
    if any(i < 1 or i > 100 for i in args.nodes) or any(i < 0 for i in args.rtt_ms):
        parser.error("receiver count must be 1–100 and RTT nonnegative")
    if not set(args.modes) <= {"http", "scp", *P2P_MODES}:
        parser.error("expected http, scp, origin-only, fixed, fixed-4, fixed-16 or adaptive modes")
    if args.source_rate_mbit is not None and (not args.netem or args.source_rate_mbit < 1):
        parser.error("--source-rate-mbit requires NetEm and a positive rate")
    if any(FIXED_BATCHES.get(mode, 0) > args.max_batch for mode in args.modes):
        parser.error("fixed batch exceeds --max-batch")
    if min(args.rate_mbit, args.timeout, args.size_mib, args.repeat) < 1 or args.slow_mbit < 0 or not 0 <= args.loss_pct < 100:
        parser.error("invalid rate, size, repeat, timeout or loss")
    tools = {"http": ["curl"], "scp": ["scp", "sshd", "ssh-keygen", "ssh-keyscan"]}
    required_tools = (["ip", "tc", "ping"] if args.netem else []) + [
        name for mode in args.modes for name in tools.get(mode, [])]
    for name in required_tools:
        if shutil.which(name) is None:
            parser.error(f"missing tool: {name}")
    if args.netem and os.geteuid() != 0:
        parser.error("NetEm mode needs an environment with network namespace and traffic control privileges")
    if P2P_MODES & set(args.modes) and not os.access(args.binary, os.X_OK):
        parser.error(f"missing executable: {args.binary}")
    return args


def main():
    args = parse()
    args.out.mkdir(parents=True, exist_ok=False)
    records = []
    with (args.out / "trials.jsonl").open("w") as raw, (args.out / "benchmark.log").open("w") as log:
        for count in args.nodes:
            for rtt in args.rtt_ms:
                for repeat in range(1, args.repeat + 1):
                    modes = args.modes[repeat % len(args.modes):] + args.modes[:repeat % len(args.modes)]
                    for mode in modes:
                        print(f"mode={mode} receivers={count} RTT={rtt}ms repeat={repeat}", flush=True)
                        with tempfile.TemporaryDirectory(prefix="yatcomnet-bench-") as temp:
                            path = Path(temp)
                            data_seed = args.seed + repeat
                            generator = random.Random(data_seed)
                            with (path / "dataset.bin").open("wb") as stream:
                                for _ in range(args.size_mib):
                                    stream.write(generator.randbytes(1 << 20))
                            topo = Topology(args, count, rtt)
                            trial = Trial(topo, args, path, log, mode, count)
                            try:
                                topo.setup()
                                before = resource.getrusage(resource.RUSAGE_CHILDREN)
                                try:
                                    result = trial.execute()
                                finally:
                                    trial.stop()
                                after = resource.getrusage(resource.RUSAGE_CHILDREN)
                            finally:
                                topo.close()
                            seconds = max(result["completion_seconds"])
                            size = args.size_mib << 20
                            record = {
                                "mode": mode, "nodes": count, "rtt_ms": rtt, "trial": repeat,
                                "netem": args.netem, "size_bytes": size, "seed": data_seed,
                                "loss_pct": args.loss_pct if args.netem else 0,
                                "rate_mbit": args.rate_mbit if args.netem else None,
                                "source_rate_mbit": topo.rate(1) if args.netem else None,
                                "slow_mbit": args.slow_mbit if args.netem else None,
                                "source_payload_fraction": round(result["source_payload_bytes"] / (size * count), 6),
                                "source_egress_utilization": (
                                    round(result["source_tx_bytes"] * 8 / (max(seconds, .000001) * topo.rate(1) * 1e6), 6)
                                    if args.netem else None),
                                "piece_size": args.piece_size, "pipeline": args.pipeline, "max_batch": args.max_batch,
                                "fixed_batch": FIXED_BATCHES.get(mode),
                                "peers": args.peers, "makespan_seconds": seconds,
                                "aggregate_payload_mbit_s": round(size * count * 8 / max(seconds, .000001) / 1e6, 3),
                                "cpu_children_seconds": round(after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime, 6),
                                **result,
                            }
                            records.append(record)
                            raw.write(json.dumps(record) + "\n")
                            raw.flush()
    fields = [key for key in records[0] if key not in {"receivers", "completion_seconds", "batch_events"}]
    with (args.out / "summary.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        detail = getattr(error, "stderr", None)
        raise SystemExit(f"benchmark failed: {error}" + (f"\n{detail.strip()}" if detail else "")) from error
