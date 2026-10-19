"""单台机器上的来源或接收端."""

import asyncio
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import tempfile
import threading
import time
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

from .signals import Variable
from .measure import make_dataset, read_download


def key(trial: str, name: str) -> str:
    return f"ycn-{trial}-{name}"


async def wait_value(name: str):
    while (value := await Variable.aget(name)) is None:
        await asyncio.sleep(.3)
    return value


@asynccontextmanager
async def command(log: Path, *args):
    with log.open("ab") as errors:
        process = await asyncio.create_subprocess_exec(
            *map(str, args), stdout=asyncio.subprocess.PIPE, stderr=errors,
        )
        try:
            yield process
        finally:
            if process.returncode is None:
                try:
                    process.terminate()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(process.wait(), 3)
                except asyncio.TimeoutError:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass
                    await process.wait()


async def read_json(process, log: Path) -> dict:
    line = await process.stdout.readline()
    if not line:
        await process.wait()
        raise RuntimeError(f"进程退出 ({process.returncode})\n{log.read_text()[-2500:]}")
    return json.loads(line)


@asynccontextmanager
async def http_source(address: str, port: int, file: Path):
    counter = 0
    lock = threading.Lock()
    path = "/" + secrets.token_urlsafe(18) + "/dataset.bin"

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            nonlocal counter
            if self.path != path:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(file.stat().st_size))
            self.end_headers()
            try:
                with file.open("rb") as stream:
                    while chunk := stream.read(256 << 10):
                        self.wfile.write(chunk)
                        with lock:
                            counter += len(chunk)
            except (BrokenPipeError, ConnectionResetError):
                return

        def log_message(self, *args):
            pass

    def payload():
        with lock:
            return counter

    server = ThreadingHTTPServer((address, port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://{address}:{server.server_port}{path}", payload
    finally:
        await asyncio.to_thread(server.shutdown)
        server.server_close()
        thread.join()


def http_download(url: str, path: Path, source: dict, timeout: float) -> dict:
    opener = build_opener(ProxyHandler({}))
    with opener.open(url, timeout=timeout) as response, path.open("xb") as output:
        if response.headers.get("Content-Length") != str(source["size_bytes"]):
            raise ValueError("HTTP Content-Length 与实验配置不符")
        shutil.copyfileobj(response, output, length=256 << 10)
    return {"sources": {source["name"]: source["size_bytes"]}}


async def serve(trial, name, host, mode, size_mib, seed, work):
    path = work / "dataset.bin"
    digest = await asyncio.to_thread(make_dataset, path, size_mib, seed)
    address = host["address"]
    port = host.get("port", 0)
    ready = {"name": name, "host": socket.gethostname(), "sha256": digest, "size_bytes": size_mib << 20}
    ready_key = key(trial, f"{name}-ready")
    stop = key(trial, "stop")
    if mode == "http":
        async with http_source(address, port, path) as (url, sent):
            await Variable.aset(ready_key, {**ready, "url": url})
            await wait_value(stop)
            return {**ready, "source_payload_bytes": sent()}

    binary = host["binary"]
    identities = Path(host["identity_dir"]).expanduser()
    log = work / "source.log"
    async with command(log, binary, "tracker", "-identity", identities / "tracker",
                       "-listen", f"{address}:{port}", "-data", work / "tracker") as tracker:
        url = (await read_json(tracker, log))["URL"]
        async with command(log, binary, "publish", "-identity", identities / name,
                           "-tracker", url, "-host", address,
                           "-listen", f"{address}:{port + 1 if port else 0}",
                           "-store", work / "cache", "-file", path) as publish:
            task = await read_json(publish, log)
            if task["sha256"] != digest:
                raise ValueError("发布文件的 SHA-256 与输入文件不符")
            await Variable.aset(ready_key, {**ready, "url": url, "task": task["id"], "peer": task["peer"]})
            await wait_value(stop)
            metrics = await source_metrics(binary, url, identities / name, task["id"], log, name)
            return {**ready, "source_payload_bytes": metrics}


async def source_metrics(binary, url, identity, task, log, name):
    # Tracker 在下一次心跳时获得源端的最终发送计数.
    await asyncio.sleep(1.2)
    async with command(log, binary, "status", "-tracker", url, "-identity", identity,
                       "-id", task) as status:
        data = await read_json(status, log)
        return next(peer["uploaded_bytes"] for peer in data["peers"] if peer["name"] == name)


async def probe_host(address: str, port: int) -> float:
    started = time.monotonic()
    async with asyncio.timeout(4):
        _, writer = await asyncio.open_connection(address, port)
        writer.close()
        await writer.wait_closed()
    return (time.monotonic() - started) * 1000


async def receive(trial, name, host, mode, origin, receiver_names, timeout_s, work):
    source = await wait_value(key(trial, f"{origin}-ready"))
    output = work / "received.bin"
    address = host["address"]
    port = host.get("port", 0)
    binary = host.get("binary", "")
    identity = Path(host.get("identity_dir", "")) / name
    if mode != "http" and (not os.access(binary, os.X_OK) or not (identity / "member.pem").is_file()):
        raise ValueError(f"{name} 缺少可执行文件或成员证书")

    # 各接收端互测实际宣告的数据端口.
    async def close_probe(_, writer):
        writer.close()
        await writer.wait_closed()

    listener = await asyncio.start_server(close_probe, address, port)
    assigned_port = listener.sockets[0].getsockname()[1]
    async with listener:
        await Variable.aset(key(trial, f"{name}-ready"),
                            {"address": address, "port": assigned_port, "host": socket.gethostname()})
        probes = {}
        for peer in receiver_names:
            if peer != name:
                other = await wait_value(key(trial, f"{peer}-ready"))
                probes[peer] = await probe_host(other["address"], other["port"])
        if "peer" in source:
            peer_host, peer_port = source["peer"].rsplit(":", 1)
        else:
            url = urlsplit(source["url"])
            peer_host, peer_port = url.hostname, url.port
        probes[origin] = await probe_host(peer_host, int(peer_port))
        await Variable.aset(key(trial, f"{name}-probe"), probes)
        release_ns = await wait_value(key(trial, "start"))
    await asyncio.sleep(max(0, (release_ns - time.time_ns()) / 1e9))
    started = time.monotonic()
    launch_offset_ms = (time.time_ns() - release_ns) / 1e6

    async def report(stats):
        output_seconds = time.monotonic() - started
        digest = await asyncio.to_thread(read_download, output, source["sha256"], source["size_bytes"])
        await Variable.aset(key(trial, f"{name}-result"), {
            "name": name, "sha256": digest, "size_bytes": source["size_bytes"],
            "output_seconds": output_seconds, "verified_seconds": time.monotonic() - started,
            "launch_offset_ms": launch_offset_ms,
            "sources": stats["sources"], "tcp_connect_ms": probes,
        })

    if mode == "http":
        stats = await asyncio.to_thread(http_download, source["url"], output, source, timeout_s)
        await report(stats)
        return

    log = work / "fetch.log"
    only_source = ["-source", origin] if mode == "origin-only" else []
    async with command(log, binary, "fetch", "-identity", identity, "-tracker", source["url"],
                       "-id", source["task"], "-host", address, "-listen", f"{address}:{assigned_port}",
                       "-store", work / "cache", "-out", output, "-keep-seeding",
                       "-timeout", f"{timeout_s}s", *only_source) as fetch:
        result = await read_json(fetch, log)
        await report(result["transfer"])
        await wait_value(key(trial, "stop"))


async def run_role(trial, name, hosts, origin, mode, size_mib, seed, timeout_s):
    host = hosts[name]
    expected = host.get("hostname")
    if expected and expected != socket.gethostname():
        raise RuntimeError(f"{name} 预期主机 {expected}，实际为 {socket.gethostname()}")
    if mode != "http":
        binary = host.get("binary", "")
        if not os.access(binary, os.X_OK):
            raise ValueError(f"{name} 无法运行 {binary!r}")
    # 角色退出时删除输入副本, 缓存和本轮临时身份以外的文件.
    with tempfile.TemporaryDirectory(prefix=f"ycn-{trial[:8]}-") as tmp:
        work = Path(tmp)
        async with asyncio.timeout(timeout_s + 45):
            if name == origin:
                result = await serve(trial, name, host, mode, size_mib, seed, work)
                await Variable.aset(key(trial, f"{name}-result"), result)
            else:
                receivers = [peer for peer in hosts if peer != origin]
                await receive(trial, name, host, mode, origin, receivers, timeout_s, work)
