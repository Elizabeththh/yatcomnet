"""导出固定多块对照与源端出口扫描的图表和原始数据。"""

import argparse
import asyncio
import base64
from collections import Counter
import json
from pathlib import Path
from statistics import median

from .plots import (
    C_ADAPT, C_FIXED, C_HTTP, C_ORIGIN, INK, MIB, MUTED,
    load_jsonl, plt, save_fig, setup_style, style_ax, write_csv,
)
from matplotlib.ticker import PercentFormatter
from prefect import flow

SOURCE = "node-1"
FIXED_MODES = {"fixed": 1, "fixed-4": 4, "fixed-16": 16}
BATCH_LABELS = {"fixed": "固定 1 块", "fixed-4": "固定 4 块",
                "fixed-16": "固定 16 块", "adaptive": "自适应"}
EGRESS_LABELS = {"http": "HTTP", "origin-only": "YatComNet 仅源端", "adaptive": "YatComNet 协作"}
EGRESS_COLORS = {"http": C_HTTP, "origin-only": C_ORIGIN, "adaptive": C_ADAPT}
EGRESS_LINES = {"http": "--", "origin-only": ":", "adaptive": "-"}
EGRESS_RATES = (50, 100, 400)


def verify_matrix(rows, modes, *, size_mib, rtt, source_rate, receiver_rate):
    keys = {(row["trial"], row["mode"]) for row in rows}
    expected = {(run, mode) for run in (1, 2, 3) for mode in modes}
    if keys != expected or len(rows) != len(expected):
        raise ValueError(f"实验矩阵不完整，预期 {len(expected)} 轮，实际 {len(rows)} 轮")
    for run in (1, 2, 3):
        if len({row["sha256"] for row in rows if row["trial"] == run}) != 1:
            raise ValueError(f"第 {run} 轮各方案输入摘要不同")
    for row in rows:
        mode = row["mode"]
        if (row["netem"], row["size_bytes"], row["rtt_ms"], row["source_rate_mbit"], row["rate_mbit"],
                row["nodes"], row["slow_mbit"], row["loss_pct"], row["piece_size"],
                row["pipeline"], row["max_batch"], row["peers"]) != (
                    True, size_mib * MIB, rtt, source_rate, receiver_rate, 10, 25, 0.02,
                    262144, 256, 16, 8):
            raise ValueError(f"实验参数不符: {mode}, 第 {row['trial']} 轮")
        times = row["completion_seconds"]
        if len(times) != 10 or len(row["receivers"]) != 10 or max(times) != row["makespan_seconds"]:
            raise ValueError("接收端完成时间记录不完整")
        copied_bytes = row["size_bytes"] * row["nodes"]
        if row["source_payload_bytes"] <= 0 or row["source_tx_bytes"] <= 0:
            raise ValueError("源端发送数据记录异常")
        if mode == "http" and row["source_payload_bytes"] != copied_bytes:
            raise ValueError("HTTP 源端有效载荷应等于总文件供给量")
        if mode != "http":
            size = row["size_bytes"]
            for peer in row["receivers"]:
                sources = peer["transfer"]["sources"]
                if peer["sha256"] != row["sha256"] or sum(sources.values()) != size:
                    raise ValueError(f"{mode} 文件校验或供给记录不完整")
                if mode == "origin-only" and sources != {SOURCE: size}:
                    raise ValueError("仅源端对照出现了其他来源")
        if mode in FIXED_MODES:
            events = row["batch_events"]
            cap = FIXED_MODES[mode]
            if row["fixed_batch"] != cap or max(event["pieces"] for event in events) != cap:
                raise ValueError(f"{mode} 的实测批次未达到设定上限")
        if mode == "adaptive" and "batch_events" in row:
            if not row["batch_events"] or max(event["pieces"] for event in row["batch_events"]) > row["max_batch"]:
                raise ValueError("自适应批次日志缺失或超过预算")


def summarize(rows, key):
    summary = []
    for label, mode in key:
        trials = [row for row_label, row in rows if row_label == label and row["mode"] == mode]
        times = [row["makespan_seconds"] for row in trials]
        source = [row["source_payload_bytes"] for row in trials]
        peer_bytes = [
            sum(n for peer in row["receivers"] if peer is not None
                for name, n in peer["transfer"]["sources"].items() if name != SOURCE)
            for row in trials
        ]
        summary.append({
            "scenario": label, "mode": mode, "repeat_count": len(trials),
            "makespan_median_s": round(median(times), 6),
            "makespan_min_s": min(times), "makespan_max_s": max(times),
            "source_payload_median_mib": median(source) / MIB,
            "source_payload_fraction": round(median(row["source_payload_fraction"] for row in trials), 6),
            "source_interface_tx_median_mib": round(median(row["source_tx_bytes"] for row in trials) / MIB, 6),
            "receiver_peer_payload_median_mib": median(peer_bytes) / MIB,
        })
    return summary


def panel_figure(title, subtitle, note):
    fig, axes = plt.subplots(1, 2, figsize=(13.3, 6.1))
    fig.subplots_adjust(left=.078, right=.968, top=.73, bottom=.21, wspace=.31)
    fig.text(.075, .925, title, weight="bold", fontsize=25, va="top")
    fig.text(.075, .83, subtitle, fontsize=12, va="top", color=MUTED)
    fig.text(.075, .045, note, fontsize=10.5, color=MUTED)
    return fig, axes


def plot_batch(rows, out):
    fig, (time_ax, sizes_ax) = panel_figure(
        "改变批次策略时，分发时间如何变化",
        "10 个接收端 · 文件 32 MiB · 100 ms RTT · 快慢出口 400/25 Mbit/s",
        "每个方案独立运行 3 轮。左图圆点为逐轮耗时，菱形为中位数。右图汇总成功回报的批次日志。",
    )
    style_ax(time_ax)
    style_ax(sizes_ax, "x")
    time_ax.set_title("整轮完成时间", loc="left", fontsize=15, weight="bold", pad=10)
    time_ax.set_ylabel("秒")
    sizes_ax.set_title("实测批次大小分布", loc="left", fontsize=15, weight="bold", pad=10)
    sizes_ax.set_xlabel("占全部批次日志的比例")
    sizes_ax.xaxis.set_major_formatter(PercentFormatter(1))
    bucket_colors = ("#BAC9D7", "#82A8BE", "#5D92B0", "#337E91", "#08695E")
    buckets = [("1 块", 1, 1), ("2–3 块", 2, 3), ("4 块", 4, 4),
               ("5–8 块", 5, 8), ("9–16 块", 9, 16)]
    per_trial = []
    for x, mode in enumerate(BATCH_LABELS):
        samples = [row for row in rows if row["mode"] == mode]
        times = [row["makespan_seconds"] for row in samples]
        color = C_ADAPT if mode == "adaptive" else C_FIXED
        middle = median(times)
        time_ax.bar(x, middle, width=.57, color=color, alpha=.24)
        time_ax.scatter([x-.1, x, x+.1], times, color=color, s=41,
                        edgecolor="white", linewidth=.7, zorder=3)
        time_ax.scatter([x], [middle], color=INK, marker="D", s=42,
                        edgecolor="white", linewidth=.7, zorder=4)
        time_ax.annotate(f"{middle:.2f}", (x, max(times)), xytext=(0, 11),
                         textcoords="offset points", ha="center", color=INK, fontsize=11)
        batch_counts = Counter()
        for row in samples:
            counter = Counter(event["pieces"] for event in row["batch_events"])
            batch_counts.update(counter)
            per_trial.extend({"mode": mode, "trial": row["trial"], "batch_pieces": n,
                              "batch_events": count} for n, count in sorted(counter.items()))
        left = 0.0
        for (label, start, end), bucket_color in zip(buckets, bucket_colors, strict=True):
            share = sum(batch_counts[n] for n in range(start, end+1)) / batch_counts.total()
            sizes_ax.barh(x, share, left=left, height=.55, color=bucket_color,
                          label=label if x == 0 else None)
            left += share
    time_ax.set_xticks(range(4), list(BATCH_LABELS.values()))
    time_ax.set_ylim(0, max(row["makespan_seconds"] for row in rows) * 1.24)
    sizes_ax.set_yticks(range(4), list(BATCH_LABELS.values()))
    sizes_ax.invert_yaxis()
    sizes_ax.set_xlim(0, 1)
    sizes_ax.legend(loc="upper left", bbox_to_anchor=(0, -.15), ncols=3, fontsize=9)
    save_fig(fig, out, "fixed-batch-control")
    write_csv(out / "tables" / "batch-events-by-size.csv", per_trial)


def plot_egress(groups, out):
    fig, (time_ax, source_ax) = panel_figure(
        "只改变源端出口时的分发收益",
        "10 个接收端 · 文件 16 MiB · 50 ms RTT · 接收端出口固定为 100/25 Mbit/s",
        "圆点为独立重复，菱形与连线为中位数。仅源端组沿用 YatComNet 的传输和校验流程。",
    )
    for ax, title in ((time_ax, "整轮完成时间"), (source_ax, "源端有效载荷占比")):
        style_ax(ax)
        ax.set_title(title, loc="left", fontsize=15, weight="bold", pad=10)
        ax.set_xscale("log", base=2)
        ax.set_xticks(EGRESS_RATES, [str(rate) for rate in EGRESS_RATES])
        ax.set_xlim(37, 535)
        ax.set_xlabel("配置的源端出口（Mbit/s，对数刻度）")
    time_ax.set_ylabel("秒")
    source_ax.yaxis.set_major_formatter(PercentFormatter(1))
    source_ax.set_ylim(0, max(row["source_payload_fraction"] for rows in groups.values() for row in rows) * 1.10)
    time_ax.set_ylim(0, max(row["makespan_seconds"] for rows in groups.values() for row in rows) * 1.10)
    for j, (mode, label) in enumerate(EGRESS_LABELS.items()):
        color = EGRESS_COLORS[mode]
        x = [rate * 2**((j-1) * .13) for rate in EGRESS_RATES]
        for ax, metric in ((time_ax, "makespan_seconds"), (source_ax, "source_payload_fraction")):
            vectors = [[row[metric] for row in groups[rate] if row["mode"] == mode]
                       for rate in EGRESS_RATES]
            ax.plot(x, [median(v) for v in vectors], color=color, marker="D", lw=1.65,
                    ms=5.2, linestyle=EGRESS_LINES[mode], label=label, zorder=3)
            for xp, samples in zip(x, vectors, strict=True):
                ax.scatter([xp * 2**-.035, xp, xp * 2**.035], samples, s=27, color=color, alpha=.70,
                           edgecolor="white", linewidth=.55, zorder=4)
    handles, labels = time_ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(.50, .135),
               ncols=3, fontsize=11)
    save_fig(fig, out, "source-egress-sweep")


def plot_receiver_progress(groups, out):
    fig, axes = plt.subplots(1, 3, figsize=(13.3, 6.1), sharex=True, sharey=True)
    fig.subplots_adjust(left=.08, right=.968, top=.73, bottom=.22, wspace=.15)
    fig.text(.075, .925, "一轮分发中，接收端何时完成", weight="bold", fontsize=25, va="top")
    fig.text(.075, .83, "源端限速扫描 · 10 个接收端 · 文件 16 MiB · 50 ms RTT",
             fontsize=12, va="top", color=MUTED)
    fig.text(.075, .045, "每条细线是一轮。粗线取三轮第 k 个接收端完成时刻的中位数，k 从 1 到 10。",
             fontsize=10.5, color=MUTED)
    end = max(row["makespan_seconds"] for rows in groups.values() for row in rows) * 1.04
    counts = [0, *range(1, 11), 10]
    records = []
    for rate, ax in zip(EGRESS_RATES, axes, strict=True):
        style_ax(ax)
        ax.set_title(f"源端 {rate} Mbit/s", loc="left", fontsize=14, weight="bold", pad=10)
        ax.set(xlim=(0, end), ylim=(0, 10.35), yticks=[0, 2, 4, 6, 8, 10], xlabel="秒")
        for mode, label in EGRESS_LABELS.items():
            color = EGRESS_COLORS[mode]
            times = [sorted(row["completion_seconds"]) for row in groups[rate] if row["mode"] == mode]
            for trial in times:
                ax.step([0, *trial, end], counts, where="post", color=color, alpha=.24, lw=1)
            medians = [median(values) for values in zip(*times, strict=True)]
            ax.step([0, *medians, end], counts, where="post", color=color, lw=2, label=label)
            records.extend({"source_rate_mbit": rate, "mode": mode, "completed_receivers": k,
                            "completion_median_s": round(seconds, 6)}
                           for k, seconds in enumerate(medians, start=1))
    axes[0].set_ylabel("已完成的接收端数")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(.50, .14),
               ncols=3, fontsize=11)
    save_fig(fig, out, "receiver-progress")
    write_csv(out / "tables" / "receiver-progress.csv", records)
    return records


@flow(name="yatcomnet.controlled-artifacts")
async def publish(out, datasets):
    from prefect.artifacts import Artifact, acreate_image_artifact, acreate_table_artifact

    for stem, rows in datasets:
        table_key = f"ycn-{stem}-summary"
        await acreate_table_artifact(rows, key=table_key)
        image = (out / "figures" / f"{stem}.png").read_bytes()
        uri = "data:image/png;base64," + base64.b64encode(image).decode("ascii")
        image_key = f"ycn-{stem}-chart"
        await acreate_image_artifact(uri, key=image_key)
        if (await Artifact.aget(key=image_key)).data != uri:
            raise RuntimeError(f"Prefect 图片回读不符: {image_key}")
        table = (await Artifact.aget(key=table_key)).data
        if (json.loads(table) if isinstance(table, str) else table) != rows:
            raise RuntimeError(f"Prefect 汇总表回读不符: {table_key}")
        print(table_key, image_key, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text())
    batch = load_jsonl(manifest["fixed_batch_control"]["400-25"])
    egress = {rate: load_jsonl(manifest[f"source_egress_{rate}"][str(rate)]) for rate in EGRESS_RATES}
    verify_matrix(batch, BATCH_LABELS, size_mib=32, rtt=100, source_rate=400, receiver_rate=400)
    for rate, rows in egress.items():
        verify_matrix(rows, EGRESS_LABELS, size_mib=16, rtt=50, source_rate=rate, receiver_rate=100)
    for run in (1, 2, 3):
        if len({row["sha256"] for rows in egress.values() for row in rows if row["trial"] == run}) != 1:
            raise ValueError(f"源端出口扫描第 {run} 轮的文件摘要不一致")
    batch_labeled = [("400/25 Mbit/s", row) for row in batch]
    egress_labeled = [(rate, row) for rate, rows in egress.items() for row in rows]
    batch_summary = summarize(batch_labeled, [("400/25 Mbit/s", mode) for mode in BATCH_LABELS])
    egress_summary = summarize(egress_labeled, [(rate, mode) for rate in EGRESS_RATES for mode in EGRESS_LABELS])
    setup_style()
    plot_batch(batch, args.out)
    plot_egress(egress, args.out)
    progress = plot_receiver_progress(egress, args.out)
    write_csv(args.out / "tables" / "fixed-batch-summary.csv", batch_summary)
    write_csv(args.out / "tables" / "source-egress-summary.csv", egress_summary)
    for name, dataset in (("fixed-batch", batch_labeled), ("source-egress", egress_labeled)):
        with (args.out / f"{name}-trials.jsonl").open("w") as stream:
            for label, row in dataset:
                stream.write(json.dumps({"scenario": label, **row}, ensure_ascii=False) + "\n")
    if args.publish:
        asyncio.run(publish(args.out, (("fixed-batch-control", batch_summary),
                                      ("source-egress-sweep", egress_summary), ("receiver-progress", progress))))
    print(f"完成 {len(batch)+sum(map(len,egress.values()))} 轮实验记录核对，已导出 {args.out}")


if __name__ == "__main__":
    main()
