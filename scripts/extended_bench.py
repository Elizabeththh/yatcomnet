#!/usr/bin/env python3
"""同场性能、持久化续传和源端下线实验."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import itertools
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from benchmark import Topology, Trial, digest
from peer_baselines import create_torrent
from scenarios import _wait_kubo_ready, write_random_pieces

MIB = 1 << 20
PEER_SCRIPT = Path(__file__).with_name("peer_baselines.py")
MODES = ("http", "libtorrent", "kubo", "adaptive")
RECOVERY_MODES = ("http-range", "libtorrent", "adaptive")


def wait_until(read, deadline, description):
    while time.monotonic() < deadline:
        value = read()
        if value:
            return value
        time.sleep(.025)
    raise TimeoutError(description)


def rotated(items, repeat):
    offset = (repeat - 1) % len(items)
    return items[offset:] + items[:offset]


class Experiment(Trial):
    def helper(self, index, mode, port, *args):
        return self.topo.cmd(index, sys.executable, str(PEER_SCRIPT), mode, self.topo.host(index),
                             str(port), *map(str, args))

    def prepare(self, snapshots=False, resume=False):
        if self.mode == "adaptive":
            commands = self.p2p()
            return self.processes[-1], commands
        if self.mode == "http":
            return None, self.http()
        if self.mode == "http-range":
            proc = self.start(*self.helper(1, "file", self.args.port, "--path", self.origin),
                              stdout=subprocess.DEVNULL)
            url = f"http://{self.topo.host(1)}:{self.args.port}/data"
            self.ready_tcp(self.topo.cmd(2, "curl", "-fsSI", "--noproxy", "*", url), proc)
            self.http_url = url
            return proc, [self.http_range()]
        if self.mode == "kubo":
            return None, self.kubo()
        tracker_url = f"http://{self.topo.host(0)}:{self.args.port}"
        proc = self.start(*self.helper(0, "tracker", self.args.port), stdout=subprocess.DEVNULL)
        self.ready_tcp(self.topo.cmd(1, "curl", "-fsS", "--noproxy", "*", tracker_url + "/health"), proc)
        torrent = self.work / "dataset.torrent"
        create_torrent(self.origin, tracker_url + "/announce", self.args.piece_size, torrent)
        source = self.start(*self.helper(1, "seed", 19432, "--path", self.work, "--torrent", torrent))
        self.read_ready(source)
        extra = (["--snapshots"] if snapshots else []) + (["--resume"] if resume else [])
        return source, [
            self.helper(i, "peer", 19432, "--path", self.work / f"peer-{i}", "--torrent", torrent, *extra)
            for i in range(2, self.count + 2)
        ]

    def http_range(self, resume=False):
        options = ("--continue-at", "-") if resume else ()
        return self.topo.cmd(2, "curl", "-fsS", "--noproxy", "*", "--max-time", str(self.args.timeout),
                             *options, "-o", str(self.output(2)), self.http_url)

    def kubo(self):
        binary = self.args.ipfs_bin
        auth = self.work / "authority"
        self.bounded_run(*self.yat(0, "network", "init", "-authority", auth))
        addresses = {}
        repos = {}
        for i in range(1, self.count + 2):
            repo = self.work / f"kubo-{i}"
            repos[i] = repo
            self.bounded_run(*self.yat(i, "kubo", "init", "-repo", repo, "-ipfs", binary,
                                      "-swarm-key", auth / "swarm.key", "-listen", self.topo.host(i),
                                      "-swarm-port", 19431))
            self.start(*self.yat(i, "kubo", "daemon", "-repo", repo, "-ipfs", binary),
                       stdout=subprocess.DEVNULL)
        for i, repo in repos.items():
            addresses[i] = _wait_kubo_ready(self.topo, i, self.args.binary, binary, repo, self.log)
        for i in range(2, self.count + 2):
            for j in range(1, i):
                self.bounded_run(*self.yat(i, "kubo", "connect", "-repo", repos[i], "-ipfs", binary,
                                          "-peer", addresses[j]))
        env = ("env", "LIBP2P_FORCE_PNET=1")
        cid = self.bounded_run(*self.topo.cmd(
            1, *env, f"IPFS_PATH={repos[1]}", str(binary), "add", "-Q", "--cid-version=1",
            f"--chunker=size-{self.args.piece_size}", "--raw-leaves=true", str(self.origin),
        )).strip()
        return [self.topo.cmd(i, *env, f"IPFS_PATH={repos[i]}", str(binary), "cat", cid)
                for i in range(2, self.count + 2)]

    def artifact(self, index):
        if self.mode == "libtorrent":
            return self.work / f"peer-{index}" / self.origin.name
        return self.output(index)

    def receive(self, command, index):
        if self.mode == "kubo":
            with self.output(index).open("wb") as output:
                return self.start(*command, stdout=output)
        return self.start(*command)

    def finish(self, process, index, expected, timeout=None):
        timeout = self.args.timeout if timeout is None else timeout
        if self.mode in ("adaptive", "libtorrent"):
            import selectors
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                if not selector.select(timeout):
                    raise TimeoutError(f"receiver {index} did not complete")
                line = process.stdout.readline()
                if not line:
                    raise RuntimeError(f"receiver {index} exited with code {process.poll()}")
                info = json.loads(line)
        else:
            process.communicate(timeout=timeout)
            if process.returncode:
                raise RuntimeError(f"receiver {index} exited with code {process.returncode}")
            info = {}
        if digest(self.artifact(index)) != expected:
            raise RuntimeError(f"receiver {index} SHA-256 mismatch")
        return info

    def pieces(self, index, hashes):
        if self.mode == "libtorrent":
            file = self.work / f"peer-{index}" / "state.json"
            try:
                return set(json.loads(file.read_text())["pieces"])
            except FileNotFoundError:
                return set()
        return {hashes[file.name] for file in (self.work / f"cache-{index}").rglob("*")
                if file.name in hashes and file.is_file()}


def compare(trial, expected):
    _, commands = trial.prepare()
    initial = trial.topo.tx()
    start = time.monotonic()
    peers = [trial.receive(cmd, i) for i, cmd in enumerate(commands, 2)]

    def finish(item):
        i, peer = item
        info = trial.finish(peer, i, expected)
        return round(time.monotonic() - start, 6), info

    with ThreadPoolExecutor(max_workers=trial.count) as pool:
        completed = list(pool.map(finish, enumerate(peers, 2)))
    times = [t for t, _ in completed]
    return {"completion_seconds": times, "first_seconds": min(times), "makespan_seconds": max(times),
            "source_tx_bytes": trial.topo.tx() - initial, "receiver_info": [info for _, info in completed],
            "verified_receivers": len(times)}


def stop_peer(peer, graceful=False):
    if peer.poll() is None:
        peer.send_signal(signal.SIGTERM if graceful else signal.SIGKILL)
    peer.wait(timeout=8)
    if graceful and peer.returncode:
        raise RuntimeError(f"failed to save resume data: {peer.returncode}")


def resume_file(trial, expected, pct, hashes):
    _, commands = trial.prepare(snapshots=True, resume=True)
    first = trial.receive(commands[0], 2)
    size = trial.origin.stat().st_size
    deadline = time.monotonic() + trial.args.timeout

    def progress():
        if first.poll() is not None:
            raise RuntimeError(f"receiver stopped before checkpoint: {first.returncode}")
        if trial.mode == "http-range":
            path = trial.output(2)
            amount = path.stat().st_size if path.exists() else 0
        else:
            amount = len(trial.pieces(2, hashes)) * trial.args.piece_size
        return amount if amount >= size * pct / 100 else 0

    wait_until(progress, deadline, "checkpoint was not reached")
    stop_peer(first, graceful=trial.mode == "libtorrent")
    if trial.mode == "http-range":
        saved = trial.output(2).stat().st_size
        command = trial.http_range(resume=True)
    else:
        saved = len(trial.pieces(2, hashes)) * trial.args.piece_size
        command = commands[0]
        if trial.mode == "libtorrent":
            import libtorrent as lt
            state = lt.read_resume_data((trial.work / "peer-2" / "resume").read_bytes())
            saved = sum(state.have_pieces) * trial.args.piece_size
            # 新会话监听新端口, 避免沿用旧连接的重连退避状态.
            command = tuple("19433" if arg == "19432" else arg for arg in command)
    if not 0 < saved < size:
        raise RuntimeError(f"invalid persisted checkpoint: {saved}/{size}")
    initial = trial.topo.tx()
    start = time.monotonic()
    peer = trial.receive(command, 2)
    info = trial.finish(peer, 2, expected)
    elapsed = time.monotonic() - start
    if trial.mode == "adaptive":
        new_bytes = info["transfer"]["downloaded_bytes"]
    elif trial.mode == "libtorrent":
        new_bytes = info["payload_download"]
    else:
        new_bytes = size - saved
    if not 0 < new_bytes <= size:
        raise RuntimeError(f"invalid resumed payload: {new_bytes}/{size}")
    return {"checkpoint_pct": pct, "retained_bytes": saved, "resumed_payload_bytes": new_bytes,
            "source_tx_bytes": trial.topo.tx() - initial, "makespan_seconds": round(elapsed, 6),
            "receiver_info": info, "verified_receivers": 1}


def loss_of_source(trial, expected, coverage, hashes):
    source, commands = trial.prepare(snapshots=True)
    start = time.monotonic()
    peers = [trial.receive(cmd, i) for i, cmd in enumerate(commands, 2)]
    count = len(hashes)
    threshold = count if coverage == "complete" else count // 4

    def sample():
        holdings = [trial.pieces(i, hashes) for i in range(2, trial.count + 2)]
        seen = len(set.union(*holdings))
        if seen >= threshold:
            return seen, [len(p) for p in holdings]
        return None

    seen, amounts = wait_until(sample, start + trial.args.timeout, "source-cut threshold")
    stop_peer(source)
    cut = time.monotonic()
    allowed = 10.0
    if coverage == "incomplete" and seen >= count:
        raise RuntimeError("pre-cut coverage already complete")

    def finish(item):
        i, peer = item
        try:
            trial.finish(peer, i, expected, allowed)
            return round(time.monotonic() - cut, 6)
        except TimeoutError:
            return None

    with ThreadPoolExecutor(max_workers=trial.count) as pool:
        times = list(pool.map(finish, enumerate(peers, 2)))
    return {"source_cut": coverage, "covered_pieces_at_cut": seen, "total_pieces": count,
            "peer_pieces_at_cut": amounts, "cut_seconds": round(cut - start, 6),
            "full_peers_at_cut": amounts.count(count),
            "post_cut_seconds": times, "post_cut_window_seconds": allowed,
            "verified_receivers": sum(t is not None for t in times)}


def cases(kind, repeat):
    if kind == "compare":
        for count, rate in ((1, 50), (10, 50), (10, 400)):
            for mode in rotated(MODES, repeat):
                yield mode, count, rate, None
    elif kind == "resume":
        for target, mode in itertools.product((25, 50, 75), rotated(RECOVERY_MODES, repeat)):
            yield mode, 1, 50, target
    else:
        for target, mode in itertools.product(("complete", "incomplete"), rotated(("libtorrent", "adaptive"), repeat)):
            yield mode, 3, 50, target


def main():
    import hashlib

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("compare", "resume", "fault"))
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--ipfs-bin", required=True, type=Path)
    parser.add_argument("--repeat", default=3, type=int)
    args = parser.parse_args()
    try:
        import libtorrent as lt
    except ModuleNotFoundError as error:
        if error.name != "libtorrent":
            raise
        parser.error("extended experiments require the libtorrent Python bindings")
    args.netem, args.rate_mbit, args.slow_mbit, args.loss_pct = True, 100, 25, .02
    args.piece_size, args.port, args.timeout = 262144, 19443, 90
    args.peers, args.pipeline, args.max_batch = 8, 256, 16
    args.out.mkdir(parents=True, exist_ok=False)
    size_mib = 16 if args.kind == "compare" else 8
    with (args.out / "trials.jsonl").open("w") as raw, (args.out / "benchmark.log").open("w") as log:
        for repeat in range(1, args.repeat + 1):
            for mode, count, source_rate, target in cases(args.kind, repeat):
                print(args.kind, repeat, mode, count, source_rate, target, flush=True)
                args.source_rate_mbit = source_rate
                with tempfile.TemporaryDirectory() as tmp:
                    topo = Topology(args, count, 50)
                    trial = Experiment(topo, args, Path(tmp), log, mode, count)
                    pieces = write_random_pieces(trial.origin, size_mib*MIB//args.piece_size,
                                                 args.piece_size, 60400+repeat)
                    expected = digest(trial.origin)
                    hashes = {hashlib.sha256(piece).hexdigest(): i for i, piece in enumerate(pieces)}
                    try:
                        topo.setup()
                        if args.kind == "compare":
                            result = compare(trial, expected)
                        elif args.kind == "resume":
                            result = resume_file(trial, expected, target, hashes)
                        else:
                            result = loss_of_source(trial, expected, target, hashes)
                    finally:
                        trial.stop()
                        topo.close()
                    row = {"kind": args.kind, "trial": repeat, "mode": mode, "receivers": count,
                           "source_rate_mbit": source_rate, "receiver_rates_mbit": [100, 25],
                           "rtt_ms": 50, "loss_pct": .02, "size_bytes": size_mib * MIB,
                           "sha256": expected, "libtorrent_version": lt.__version__,
                           **result}
                    raw.write(json.dumps(row) + "\n")
                    raw.flush()


if __name__ == "__main__":
    main()
