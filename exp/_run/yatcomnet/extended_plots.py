"""补充实验图表与复核."""

import argparse
import asyncio
from base64 import b64encode
from collections import defaultdict
from itertools import product
import json
from pathlib import Path
from statistics import median

from matplotlib.ticker import PercentFormatter
from prefect import flow

from .plots import C_ADAPT, C_FIXED, C_HTTP, C_KUBO, C_SCP, MIB
from .plots import load_jsonl, plt, save_fig, setup_style, style_ax, write_csv

LABELS = {"http": "HTTP", "http-range": "HTTP Range", "libtorrent": "BitTorrent",
          "kubo": "Kubo", "adaptive": "YatComNet"}
COLORS = {"http": C_HTTP, "http-range": C_HTTP, "libtorrent": C_SCP, "kubo": C_KUBO, "adaptive": C_ADAPT}
STEMS = {"compare": "private-p2p-comparison", "resume": "restart-resume-comparison",
         "fault": "origin-loss-piece-coverage", "lan": "three-host-ssh-distribution"}
COMPARE_MODES = ("http", "libtorrent", "kubo", "adaptive")
RESUME_MODES = ("http-range", "libtorrent", "adaptive")
FAULT_MODES = ("libtorrent", "adaptive")
COMPARE_CASES = ((1, 50), (10, 50), (10, 400))
FAULT_CASES = ("incomplete", "complete")
LAN_MODES = ("http", "origin-only", "adaptive")


def check(rows, kind):
    if kind == "compare":
        dims = [(*pair, mode) for pair, mode in product(COMPARE_CASES, COMPARE_MODES)]
        keys = [(r["receivers"], r["source_rate_mbit"], r["mode"], r["trial"]) for r in rows]
    elif kind == "resume":
        dims = list(product((25, 50, 75), RESUME_MODES))
        keys = [(r["checkpoint_pct"], r["mode"], r["trial"]) for r in rows]
    elif kind == "fault":
        dims = list(product(FAULT_CASES, FAULT_MODES))
        keys = [(r["source_cut"], r["mode"], r["trial"]) for r in rows]
    else:
        dims = [(mode,) for mode in LAN_MODES]
        keys = [(r["mode"], r["trial"]) for r in rows]
    expected = {(*dim, trial) for dim, trial in product(dims, (1, 2, 3))}
    if len(rows) != len(expected) or set(keys) != expected:
        raise ValueError(f"{kind} 样本或方案矩阵不完整")
    for trial in (1, 2, 3):
        if len({r["sha256"] for r in rows if r["trial"] == trial}) != 1:
            raise ValueError(f"{kind} 输入摘要不一致")
    for row in rows:
        receivers = 2 if kind == "lan" else row["receivers"]
        if kind != "fault" and row["verified_receivers"] != receivers:
            raise ValueError(f"{kind} 交付不足")
        if kind == "fault" and (row["covered_pieces_at_cut"] == row["total_pieces"]) != (row["source_cut"] == "complete"):
            raise ValueError("掉源时的分块覆盖不符合试验条件")


def group(kind, row):
    if kind == "compare":
        return f'{row["receivers"]} 端 · {row["source_rate_mbit"]} Mbit/s'
    if kind == "resume":
        return f'{row["checkpoint_pct"]}% 中断'
    return {"incomplete": "接收端尚缺块", "complete": "接收端合计覆盖全部块"}[row["source_cut"]]


def sample(row, field):
    if field == "verified_fraction":
        return row["verified_receivers"] / row["receivers"]
    if field == "coverage_fraction":
        return row["covered_pieces_at_cut"] / row["total_pieces"]
    if field.endswith("_mib"):
        return row[field.removesuffix("_mib") + "_bytes"] / MIB
    return row[field]


METRICS = {
    "compare": (("first_seconds", "首个完成 (s)"), ("makespan_seconds", "全部完成 (s)"),
                ("source_tx_mib", "源端发送 (MiB)")),
    "resume": (("makespan_seconds", "续传时间 (s)"), ("retained_mib", "保留数据 (MiB)"),
               ("resumed_payload_mib", "新下载 (MiB)")),
    "fault": (("coverage_fraction", "下线前覆盖率"), ("verified_fraction", "10 s 完成率")),
}


def plot(kind, rows, out):
    categories = list(dict.fromkeys(group(kind, r) for r in rows))
    if kind == "fault":
        categories = ["接收端尚缺块", "接收端合计覆盖全部块"]
    modes = [mode for mode in LABELS if any(r["mode"] == mode for r in rows)]
    groups = defaultdict(list)
    for row in rows:
        groups[group(kind, row), row["mode"]].append(row)
    metrics = METRICS[kind]
    ticks = {"compare": ("1 / 50", "10 / 50", "10 / 400"),
             "resume": ("25", "50", "75"), "fault": ("缺块", "全覆盖")}[kind]
    xlabel = {"compare": "接收端数 / 源端限速 (Mbit/s)", "resume": "中断阈值 (%)", "fault": ""}[kind]
    fig, axes = plt.subplots(1, len(metrics), figsize=(4.1*len(metrics), 4.0))
    fig.subplots_adjust(left=.075, right=.977, top=.94, bottom=.27, wspace=.36)
    summaries = [{"scenario": c, "mode": m, "repeats": len(groups[c, m])}
                 for c, m in product(categories, modes)]
    for ax, (field, title) in zip(axes, metrics, strict=True):
        style_ax(ax)
        ax.set_ylabel(title)
        ax.set_xlabel(xlabel)
        ax.set_xticks(range(len(categories)), ticks)
        if kind == "fault":
            ax.set_ylim(-.045, 1.07)
            ax.set_yticks([0, .25, .50, .75, 1])
            ax.yaxis.set_major_formatter(PercentFormatter(1))
        else:
            ax.set_ylim(0, max(sample(r, field) for r in rows) * 1.12)
        ax.set_xlim(-.48, len(categories)-.52)
        for j, mode in enumerate(modes):
            offset = (j - (len(modes)-1)/2) * .19
            color = COLORS[mode]
            for i, label in enumerate(categories):
                values = [sample(r, field) for r in groups[label, mode]]
                middle = median(values)
                summary = summaries[i * len(modes) + j]
                for suffix, value in zip(("median", "min", "max"), (middle, min(values), max(values)), strict=True):
                    summary[f"{field}_{suffix}"] = round(value, 6)
                pos = i + offset
                ax.vlines(pos, min(values), max(values), color=color, lw=1, zorder=2)
                ax.scatter([pos-.04, pos, pos+.04], values, color=color, s=16, alpha=.52, zorder=3)
                ax.scatter([pos], [middle], color=color, edgecolor="white", linewidth=.45, s=42, marker="D",
                           label=LABELS[mode] if i == 0 else None, zorder=4)
    if kind == "fault":
        for summary in summaries:
            samples = groups[summary["scenario"], summary["mode"]]
            times = [t for row in samples
                     for t, pieces in zip(row["post_cut_seconds"], row["peer_pieces_at_cut"], strict=True)
                     if t is not None and pieces < row["total_pieces"]]
            summary["full_peers_at_cut"] = sum(r["full_peers_at_cut"] for r in samples)
            summary["verified_receivers"] = sum(r["verified_receivers"] for r in samples)
            summary["post_cut_previously_incomplete_receiver_median_s"] = median(times) if times else None
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", bbox_to_anchor=(.5, .026), ncols=len(modes), fontsize=10)
    save_fig(fig, out, STEMS[kind])
    write_csv(out / "tables" / f"{kind}-summary.csv", summaries)
    return summaries


def plot_lan(rows, out):
    names = {"http": "HTTP", "origin-only": "仅源端", "adaptive": "协作"}
    colors = (C_HTTP, C_FIXED, C_ADAPT)
    fig, (times_ax, bytes_ax) = plt.subplots(1, 2, figsize=(8.5, 3.9))
    fig.subplots_adjust(left=.098, right=.971, top=.94, bottom=.17, wspace=.33)
    for ax, title in ((times_ax, "最慢接收端完成 (s)"), (bytes_ax, "有效载荷 (MiB)")):
        style_ax(ax)
        ax.set_ylabel(title)
        ax.set_xticks(range(3), list(names.values()))
        ax.set_xlim(-.48, 2.48)
    summary = []
    for i, (mode, color) in enumerate(zip(names, colors, strict=True)):
        trials = [r for r in rows if r["mode"] == mode]
        times = [r["makespan_seconds"] for r in trials]
        mid = median(times)
        origin = median(r["source_payload_bytes"] for r in trials) / MIB
        peer = median(r["peer_payload_bytes"] for r in trials) / MIB
        times_ax.vlines(i, min(times), max(times), color=color, lw=1, zorder=2)
        times_ax.scatter([i-.08, i, i+.08], times, color=color, s=21, alpha=.55, zorder=3)
        times_ax.scatter([i], [mid], marker="D", color=color, edgecolor="white", linewidth=.4, s=45, zorder=4)
        bytes_ax.bar(i, origin, color=C_HTTP, width=.53, label="源端" if i == 0 else None)
        bytes_ax.bar(i, peer, bottom=origin, color=C_ADAPT, width=.53, label="其他接收端" if i == 0 else None)
        summary.append({"mode": mode, "repeats": len(trials), "makespan_median_s": mid,
                        "makespan_min_s": min(times), "makespan_max_s": max(times),
                        "source_payload_median_mib": origin, "peer_payload_median_mib": peer})
    bytes_ax.legend(loc="upper right")
    times_ax.set_ylim(0, max(r["makespan_seconds"] for r in rows)*1.12)
    bytes_ax.set_ylim(0, 2.5 * rows[0]["size_bytes"] / MIB)
    save_fig(fig, out, STEMS["lan"])
    write_csv(out/"tables"/"lan-summary.csv", summary)
    return summary


@flow(name="yatcomnet.extended-artifacts")
async def publish(out, all_summaries):
    from prefect.artifacts import Artifact, acreate_image_artifact, acreate_table_artifact

    for kind, rows in all_summaries.items():
        key = f"ycn-extended-{kind}"
        uri = "data:image/png;base64," + b64encode((out/"figures"/f"{STEMS[kind]}.png").read_bytes()).decode()
        await acreate_table_artifact(rows, key=f"{key}-summary")
        await acreate_image_artifact(uri, key=f"{key}-chart")
        if (await Artifact.aget(key=f"{key}-chart")).data != uri:
            raise ValueError(f"{key}-chart 回读失败")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for kind in STEMS:
        parser.add_argument(f"--{kind}", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    setup_style()
    summaries = {}
    for kind in STEMS:
        path = getattr(args, kind)
        if path:
            rows = load_jsonl(path)
            check(rows, kind)
            if kind == "lan":
                topo = path/"topology.json"
                topology = json.loads(topo.read_text())
                if len(set(topology["physical_hosts"].values())) != 3:
                    raise ValueError("真机数量异常")
                summaries[kind] = plot_lan(rows, args.out)
                (args.out/"lan-topology.json").write_bytes(topo.read_bytes())
            else:
                summaries[kind] = plot(kind, rows, args.out)
            (args.out / f"{kind}-trials.jsonl").write_bytes((path / "trials.jsonl").read_bytes())
            print(kind, len(rows))
    if args.publish and summaries:
        asyncio.run(publish(args.out, summaries))


if __name__ == "__main__":
    main()
