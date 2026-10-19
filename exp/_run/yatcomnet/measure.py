"""数据生成, 文件校验和实验指标."""

import hashlib
import random
from pathlib import Path


def make_dataset(path: Path, size_mib: int, seed: int) -> str:
    generator = random.Random(seed)
    digest = hashlib.sha256()
    with path.open("xb") as stream:
        for _ in range(size_mib):
            block = generator.randbytes(1 << 20)
            stream.write(block)
            digest.update(block)
    return digest.hexdigest()


def read_download(path: Path, expected: str, size: int) -> str:
    with path.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if path.stat().st_size != size or actual != expected:
        raise ValueError(f"{path.name} 大小或 SHA-256 不一致")
    return actual


def summarize(origin: str, source: dict, receivers: list[dict]) -> dict:
    size = source["size_bytes"]
    if any(r["sha256"] != source["sha256"] or r["size_bytes"] != size for r in receivers):
        raise ValueError("接收文件大小或 SHA-256 不一致")
    if any(sum(r["sources"].values()) != size for r in receivers):
        raise ValueError("来源字节数之和与接收文件大小不一致")
    return {
        "sha256": source["sha256"],
        "size_bytes": size,
        "receiver_count": len(receivers),
        "source_payload_bytes": source["source_payload_bytes"],
        "source_payload_fraction": source["source_payload_bytes"] / (size * len(receivers)),
        "peer_payload_bytes": sum(
            n for r in receivers for name, n in r["sources"].items() if name != origin
        ),
        "slowest_receiver_seconds": max(r["verified_seconds"] for r in receivers),
    }
