#!/usr/bin/env python3
"""隔离实验使用的私有 BT 节点和 HTTP Range 服务."""

import argparse
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
import ipaddress
import json
from pathlib import Path
import shutil
import signal
import time
from urllib.parse import unquote_to_bytes


def file_server(host, port, path):
    class FileHandler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.send_file(False)

        def do_GET(self):
            self.send_file(True)

        def send_file(self, body):
            if self.path != "/data":
                self.send_error(404)
                return
            size = path.stat().st_size
            offset = 0
            requested = self.headers.get("Range")
            if requested:
                prefix, _, rest = requested.partition("=")
                start, _, end = rest.partition("-")
                if prefix != "bytes" or not start.isdigit() or end or int(start) >= size:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.end_headers()
                    return
                offset = int(start)
            self.send_response(206 if requested else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(size - offset))
            if requested:
                self.send_header("Content-Range", f"bytes {offset}-{size-1}/{size}")
            self.end_headers()
            if body:
                try:
                    with path.open("rb") as stream:
                        stream.seek(offset)
                        shutil.copyfileobj(stream, self.wfile)
                except (BrokenPipeError, ConnectionResetError):
                    pass

    return ThreadingHTTPServer((host, port), FileHandler)


def tracker(host, port):
    import libtorrent as lt

    swarms = {}

    class TrackerHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            path, _, query = self.path.partition("?")
            if path == "/health":
                self.send_response(200)
                self.end_headers()
                return
            if path != "/announce":
                self.send_error(404)
                return
            fields = {k: unquote_to_bytes(v) for chunk in query.split("&") if "=" in chunk
                      for k, v in [chunk.split("=", 1)]}
            try:
                peer = (self.client_address[0], int(fields["port"]))
                info = fields["info_hash"]
                packed_ip = ipaddress.IPv4Address(peer[0]).packed
                if len(info) != 20 or not 0 < peer[1] < 65536:
                    raise ValueError("invalid announcement")
            except (ValueError, KeyError):
                self.send_error(400)
                return
            swarm = swarms.setdefault(info, {})
            now = time.monotonic()
            for key, (_, updated) in list(swarm.items()):
                if now - updated > 25:
                    del swarm[key]
            if fields.get("event") == b"stopped":
                swarm.pop(peer, None)
            else:
                swarm[peer] = (packed_ip + peer[1].to_bytes(2, "big"), now)
            out = lt.bencode({b"interval": 2, b"min interval": 1,
                              b"peers": b"".join(value for key, (value, _) in swarm.items() if key != peer)})
            self.send_response(200)
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            try:
                self.wfile.write(out)
            except (BrokenPipeError, ConnectionResetError):
                pass

    with HTTPServer((host, port), TrackerHandler) as server:
        server.serve_forever()


def create_torrent(origin, announce, piece_size, path):
    import libtorrent as lt

    files = lt.file_storage()
    files.add_file(origin.name, origin.stat().st_size)
    torrent = lt.create_torrent(files, piece_size, lt.create_torrent.v1_only)
    torrent.set_priv(True)
    torrent.add_tracker(announce)
    lt.set_piece_hashes(torrent, str(origin.parent))
    path.write_bytes(lt.bencode(torrent.generate()))
    assert lt.torrent_info(str(path)).priv()


def run_peer(torrent, directory, host, port, *, seed=False, snapshots=False, resume=False):
    import libtorrent as lt

    directory.mkdir(parents=True, exist_ok=True)
    state_path = directory / "state.json"
    resume_path = directory / "resume"
    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    session = lt.session({
        "listen_interfaces": f"{host}:{port}", "outgoing_interfaces": host,
        "enable_dht": False, "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
        "enable_outgoing_utp": False, "enable_incoming_utp": False,
        "min_announce_interval": 1, "min_reconnect_time": 1,
    })
    params = lt.read_resume_data(resume_path.read_bytes()) if resume_path.exists() else lt.add_torrent_params()
    params.ti = lt.torrent_info(str(torrent))
    params.save_path = str(directory)
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    if seed:
        params.flags |= lt.torrent_flags.seed_mode
    handle = session.add_torrent(params)
    complete = False
    while not stopped:
        status = handle.status()
        if snapshots:
            state = {"pieces": [i for i, present in enumerate(status.pieces) if present],
                     "payload_download": status.total_payload_download}
            temp = state_path.with_suffix(".tmp")
            temp.write_text(json.dumps(state))
            temp.replace(state_path)
        if status.is_seeding and not complete:
            print(json.dumps({"complete": True, "payload_download": status.total_payload_download,
                              "version": lt.__version__}), flush=True)
            complete = True
        time.sleep(.035 if snapshots else .075)
    if resume:
        handle.pause()
        handle.save_resume_data(lt.torrent_handle.flush_disk_cache)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            session.wait_for_alert(200)
            for alert in session.pop_alerts():
                if isinstance(alert, lt.save_resume_data_alert):
                    resume_path.write_bytes(lt.write_resume_data_buf(alert.params))
                    return
                if isinstance(alert, lt.save_resume_data_failed_alert):
                    raise RuntimeError(alert.message())
        raise TimeoutError("libtorrent resume data")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("tracker", "file", "seed", "peer"))
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("--path", type=Path)
    parser.add_argument("--torrent", type=Path)
    parser.add_argument("--snapshots", action="store_true")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.mode == "tracker":
        tracker(args.host, args.port)
    elif args.mode == "file":
        with file_server(args.host, args.port, args.path) as server:
            server.serve_forever()
    else:
        run_peer(args.torrent, args.path, args.host, args.port, seed=args.mode == "seed",
                 snapshots=args.snapshots, resume=args.resume)


if __name__ == "__main__":
    main()
