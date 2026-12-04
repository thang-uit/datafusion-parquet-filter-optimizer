"""Notebook presentation: measured timings, visible failures, and inspectable plans."""

from __future__ import annotations

import html
import json
import re
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from IPython.display import HTML, SVG, display

# Different from the blue/orange author chart. Color is paired with explicit
# labels, and an outline distinguishes the proposed method in printed figures.
COLORS = {
    "batched": "#008C95",
    "previous": "#A16207",
    "default": "#475569",
    "adaptive": "#7C3AED",
    "duckdb": "#65823D",
    "postgres": "#BE185D",
    "on": "#008C95",
    "off": "#A8A29E",
}
LABELS = {
    "batched": "DataFusion batch 32K",
    "previous": "Bộ lựa chọn v3",
    "default": "DataFusion gốc",
    "adaptive": "DataFusion + bộ lựa chọn",
    "duckdb": "DuckDB",
    "postgres": "PostgreSQL",
    "on": "Luôn bật",
    "off": "Luôn tắt",
}
plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 11,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.titleweight": "bold",
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "savefig.dpi": 180,
    }
)


def intro():
    """Small self-contained header. No external fonts, scripts, or CDN assets."""
    display(
        HTML("""<div style="padding:22px 26px;border-left:5px solid #7C3AED;
      background:#F5F3FF;color:#1E293B;border-radius:0 12px 12px 0">
      <div style="font-size:12px;letter-spacing:1.5px;color:#6D28D9">PARQUET FILTER LAB</div>
      <h1 style="margin:8px 0;font-size:28px;color:#1E293B">Lựa chọn chiến lược lọc theo chi phí</h1>
      <div>Apache DataFusion · TPC-H · NYC Yellow Taxi</div></div>""")
    )


def inventory(manifest: Path) -> pd.DataFrame:
    """Read the frozen manifest rather than scanning millions of records again."""
    m = json.loads(manifest.read_text())
    frame = pd.DataFrame(m["files"])
    grouped = frame.groupby("table", sort=False).agg(
        rows=("rows", "sum"),
        row_groups=("row_groups", "sum"),
        files=("path", "count"),
        bytes=("bytes", "sum"),
    )
    grouped["Parquet (MiB)"] = grouped.pop("bytes") / 1024**2
    grouped.columns = ["Số dòng", "Nhóm hàng", "Số tệp", "Parquet (MiB)"]
    return grouped


def read_runs(folder: Path) -> pd.DataFrame:
    frame = pd.DataFrame(
        json.loads(line) for line in (folder / "runs.jsonl").read_text().splitlines()
    )
    return frame.loc[~frame["warmup"]].copy()


def _median_ci(values):
    """Percentile bootstrap CI for descriptive medians; not an IID guarantee."""
    values = np.asarray(values, dtype=float)
    if len(values) < 3:
        return float(np.median(values)), np.nan, np.nan
    rng = np.random.default_rng(42)
    medians = np.median(rng.choice(values, size=(2000, len(values)), replace=True), axis=1)
    low, high = np.quantile(medians, [0.025, 0.975])
    return float(np.median(values)), float(low), float(high)


def summary(folder: Path) -> pd.DataFrame:
    """Only report complete, correct groups. Failures remain visible in read_runs."""
    frame = read_runs(folder)
    expected = json.loads((folder / "experiment.json").read_text())["repeats"]
    result = []
    for (query, strategy), group in frame.groupby(["query", "strategy"], sort=True):
        if (
            len(group) != expected
            or not group["status"].eq("ok").all()
            or not group["correct"].all()
        ):
            continue
        median, low, high = _median_ci(group["total_ms"])
        selection = [sum(d["selection_ms"] for d in ds) for ds in group["decisions"]]
        result.append(
            {
                "query": query,
                "strategy": strategy,
                "median_ms": median,
                "ci_low_ms": low,
                "ci_high_ms": high,
                "repeats": len(group),
                "selection_ms": float(np.median(selection)),
                "execution_ms": float(group["execution_ms"].median()),
            }
        )
    return pd.DataFrame(result)


def status_table(folder: Path):
    frame = read_runs(folder)
    table = frame.groupby(["query", "strategy", "status"]).size().unstack(fill_value=0)
    display(table.style.set_caption("Trạng thái tất cả lượt đo, gồm cả lỗi và timeout"))


def paired_speedups(folder: Path, baseline="default", candidate="adaptive") -> pd.DataFrame:
    """Descriptive paired bootstrap; preserve the repetition blocks across modes."""
    frame = read_runs(folder)
    expected = json.loads((folder / "experiment.json").read_text())["repeats"]
    valid = frame[
        frame.status.eq("ok")
        & frame.correct.eq(True)
        & frame.strategy.isin([baseline, candidate])
    ]
    rows = []
    for query, group in valid.groupby("query", sort=True):
        pairs = group.pivot(index="repetition", columns="strategy", values="total_ms")
        if not {baseline, candidate}.issubset(pairs.columns) or len(pairs) != expected:
            continue
        values = pairs[[baseline, candidate]].to_numpy()
        if not np.isfinite(values).all() or (values <= 0).any():
            continue
        ratio = np.median(values[:, 0]) / np.median(values[:, 1])
        low = high = np.nan
        if len(values) >= 3:
            indices = np.random.default_rng(42).integers(0, len(values), size=(2000, len(values)))
            sampled = values[indices]
            ratios = np.median(sampled[:, :, 0], axis=1) / np.median(sampled[:, :, 1], axis=1)
            low, high = np.quantile(ratios, [0.025, 0.975])
        rows.append(
            {"query": query, "speedup": ratio, "ci_low": low, "ci_high": high, "pairs": len(values)}
        )
    return pd.DataFrame(rows, columns=["query", "speedup", "ci_low", "ci_high", "pairs"])


def latency_table(folder: Path) -> pd.DataFrame:
    """Actual elapsed time first. Missing groups remain missing, never zero."""
    stats = summary(folder)
    pivot = stats.pivot(index="query", columns="strategy", values="median_ms")
    columns = [s for s in ["default", "previous", "adaptive", "batched"] if s in pivot]
    table = pivot.reindex(sorted(read_runs(folder)["query"].unique()))[columns].copy()
    if {"default", "adaptive"}.issubset(table.columns):
        table["Giảm (ms)"] = table["default"] - table["adaptive"]
        table["Giảm (%)"] = 100 * (1 - table["adaptive"] / table["default"])
    table = table.rename(columns={s: LABELS[s] + " (ms)" for s in columns})
    display(table.style.format("{:.3f}", na_rep="—").set_caption(
        "Thời gian thu đủ kết quả · trung vị các lượt chính · giảm dương là nhanh hơn"))
    table.to_csv(folder / "latency.csv")
    return table


def effect_summary(folder: Path) -> pd.DataFrame:
    """Separate lower medians from practical gains with a descriptive interval."""
    runs = read_runs(folder)
    total = runs["query"].nunique()
    rows = []
    for strategy in ["previous", "adaptive", "batched"]:
        if strategy not in set(runs.strategy):
            continue
        pairs = paired_speedups(folder, candidate=strategy)
        if pairs.empty:
            continue
        saving = 100 * (1 - 1 / pairs.speedup)
        rows.append({"Phương án": LABELS[strategy], "Đủ cặp / tổng": f"{len(pairs)}/{total}",
                     "Thời gian thấp hơn": int((saving > 0).sum()),
                     "Giảm ≥5%, CI trên 1": int(((saving >= 5) & (pairs.ci_low > 1)).sum()),
                     "Tăng ≥5%, CI dưới 1": int(((saving <= -5) & (pairs.ci_high < 1)).sum()),
                     "Giảm TB nhân (%)": 100*(1-np.exp(-np.log(pairs.speedup).mean()))})
    table = pd.DataFrame(rows)
    display(table.style.format({"Giảm TB nhân (%)": "{:.2f}"}).set_caption(
        "So với DataFusion gốc · ngưỡng thực tiễn 5% · CI bootstrap mang tính mô tả"))
    table.to_csv(folder / "effect-summary.csv", index=False)
    return table


def plot_timings(folder: Path, title: str, strategies=None, *, show_speedup=True):
    """Grouped timing bars and a separate speedup figure. Save exportable PNG/SVG."""
    chart_prefix = "timings-strategies" if strategies is not None else "timings-engines"
    stats = summary(folder)
    if stats.empty:
        raise ValueError("No complete, correct measurements available")
    strategies = strategies or [
        s for s in ["default", "previous", "adaptive", "duckdb", "postgres"] if s in set(stats.strategy)
    ]
    # PostgreSQL can be orders of magnitude slower on this analytical workload.
    # A labelled log axis keeps every engine visible without hiding outliers.
    visible = stats[stats.strategy.isin(strategies)]["median_ms"]
    logarithmic = chart_prefix == "timings-engines" and visible.max() / visible.min() > 50
    # Keep failed queries on the axis too. A missing bar must never look like
    # a zero-duration run or silently disappear from the strategy comparison.
    runs = read_runs(folder)
    queries = sorted(runs[runs.strategy.isin(strategies)]["query"].unique())
    # Balance panels: 12 queries should appear as 6+6, not an 11+1 layout.
    chunks = [list(chunk) for chunk in np.array_split(queries, max(1, (len(queries) + 10) // 11))]
    figure, axes = plt.subplots(len(chunks), 1, figsize=(15, 4.6 * len(chunks)), squeeze=False)
    for axis, chunk in zip(axes[:, 0], chunks, strict=True):
        x = np.arange(len(chunk))
        width = 0.78 / len(strategies)
        for i, strategy in enumerate(strategies):
            group = stats[stats.strategy == strategy].set_index("query").reindex(chunk)
            values = group["median_ms"].to_numpy()
            offset = x - 0.39 + width * (i + 0.5)
            errors = np.stack(
                [values - group.ci_low_ms.to_numpy(), group.ci_high_ms.to_numpy() - values]
            )
            axis.bar(
                offset,
                values,
                width * 0.93,
                color=COLORS[strategy],
                label=LABELS[strategy],
                edgecolor="#3B0764" if strategy == "adaptive" else "white",
                linewidth=0.7,
            )
            missing = ~np.isfinite(values)
            axis.scatter(
                offset[missing],
                np.full(missing.sum(), 0.025),
                marker="x",
                color="#BE185D",
                s=28,
                linewidths=1.3,
                transform=axis.get_xaxis_transform(),
                zorder=5,
            )
            valid = np.isfinite(errors).all(axis=0)
            axis.errorbar(
                offset[valid],
                values[valid],
                yerr=errors[:, valid],
                fmt="none",
                color="#334155",
                capsize=2,
                linewidth=0.7,
            )
        axis.set_xticks(x, chunk)
        axis.set_ylabel(
            "Thời gian toàn bộ (ms, thang log)" if logarithmic else "Thời gian toàn bộ (ms)"
        )
        axis.grid(axis="y", color="#E2E8F0", linewidth=0.8)
        axis.set_axisbelow(True)
        if logarithmic:
            axis.set_yscale("log")
        else:
            axis.set_ylim(bottom=0)
    figure.suptitle(title, fontsize=17, x=0.07, ha="left", y=0.995)
    handles, legend_labels = axes[0, 0].get_legend_handles_labels()
    figure.legend(
        handles,
        legend_labels,
        frameon=False,
        ncols=min(4, len(strategies)),
        loc="upper left",
        bbox_to_anchor=(0.07, 0.955),
        borderaxespad=0,
    )
    figure.text(
        0.07,
        0.025,
        "Trung vị · CI bootstrap 95% khi có ≥3 lượt · gồm đăng ký, lập kế hoạch, lấy mẫu và thực thi",
        color="#64748B",
        fontsize=10,
    )
    figure.text(
        0.07, 0.008, "×: không có nhóm đo đủ và đúng, không phải thời gian bằng 0",
        color="#BE185D", fontsize=9,
    )
    figure.tight_layout(rect=(0, 0.055, 1, 0.92))
    for suffix in ["png", "svg"]:
        figure.savefig(folder / f"{chart_prefix}.{suffix}", bbox_inches="tight")
    display(figure)
    plt.close(figure)
    pivot = stats.pivot(index="query", columns="strategy", values="median_ms")
    if show_speedup and {"default", "adaptive"}.issubset(pivot.columns):
        intervals = paired_speedups(folder).set_index("query")
        speedup = intervals.speedup
        fig, ax = plt.subplots(figsize=(15, 3.8))
        x = np.arange(len(speedup))
        colors = [
            "#7C3AED" if lo > 1 else "#BE185D" if hi < 1 else "#94A3B8"
            for lo, hi in zip(intervals.ci_low, intervals.ci_high, strict=True)
        ]
        ax.bar(x, speedup, color=colors)
        ax.set_xticks(x, speedup.index)
        good = np.isfinite(intervals[["ci_low", "ci_high"]]).all(axis=1).to_numpy()
        centers = (intervals.ci_low.to_numpy() + intervals.ci_high.to_numpy()) / 2
        half = (intervals.ci_high.to_numpy() - intervals.ci_low.to_numpy()) / 2
        ax.errorbar(x[good], centers[good], yerr=half[good], fmt="none", color="#334155", capsize=2)
        ax.axhline(1, color="#475569", linestyle="--", linewidth=1)
        ax.set_ylabel("DataFusion gốc / bản lựa chọn")
        ax.set_title(
            "Trên 1×: nhanh hơn · CI bootstrap theo cặp 95% mang tính mô tả",
            loc="left",
            fontsize=13,
        )
        ax.grid(axis="y", color="#E2E8F0")
        ax.set_axisbelow(True)
        excluded = sorted(set(queries) - set(speedup.index))
        note = f"{len(speedup)}/{len(queries)} truy vấn đủ cặp đo hợp lệ"
        if excluded:
            note += " · Không tính: " + ", ".join(excluded)
        fig.text(0.06, 0.01, note, color="#64748B", fontsize=10)
        fig.tight_layout(rect=(0, 0.06, 1, 1))
        fig.savefig(folder / "speedup.png", bbox_inches="tight")
        display(fig)
        plt.close(fig)
    stats.to_csv(folder / "summary.csv", index=False)
    return stats


def plot_latency_changes(folder: Path, title: str):
    """Show signed savings and actual milliseconds, retaining failed queries.

    Tiny differences disappear in grouped bars. This companion figure prints
    both medians beside every query and never substitutes zero for missing data.
    Intervals reuse the paired bootstrap of the measured repetition blocks.
    """
    stats = summary(folder)
    times = stats.pivot(index="query", columns="strategy", values="median_ms")
    queries = sorted(read_runs(folder)["query"].unique())
    times = times.reindex(queries)
    intervals = paired_speedups(folder).set_index("query").reindex(queries)
    savings = 100 * (1 - 1 / intervals.speedup)
    low = 100 * (1 - 1 / intervals.ci_low)
    high = 100 * (1 - 1 / intervals.ci_high)
    y = np.arange(len(queries))
    fig, axis = plt.subplots(figsize=(14, max(5.8, 0.39 * len(queries) + 1.7)))
    colors = [
        "#BE185D" if value < 0 else "#7C3AED" if value >= 5 and lo > 1 else "#94A3B8"
        for value, lo in zip(savings, intervals.ci_low, strict=True)
    ]
    axis.barh(y, savings, color=colors, height=0.58)
    good = np.isfinite(low) & np.isfinite(high)
    # Plot interval endpoints directly: a percentile interval need not be
    # centered on the sample's ratio of medians.
    center = (low + high) / 2
    axis.errorbar(center[good], y[good], xerr=((high - low) / 2)[good],
                  fmt="none", ecolor="#334155", capsize=2, linewidth=0.8)
    axis.axvline(0, color="#475569", linewidth=1)
    axis.axvline(5, color="#CBD5E1", linewidth=1, linestyle="--")
    finite = pd.concat([savings, low, high]).dropna()
    lower = min(-8.0, float(finite.min()) - 5) if not finite.empty else -8.0
    upper = max(12.0, float(finite.max()) + 8) if not finite.empty else 12.0
    axis.set_xlim(lower, upper)
    for i, query in enumerate(queries):
        value = savings.loc[query]
        if np.isfinite(value):
            endpoint = high.loc[query] if value >= 0 else low.loc[query]
            # Keep the number outside the whisker, otherwise the confidence
            # interval crosses the text and looks like a strikethrough.
            edge = value
            if np.isfinite(endpoint):
                edge = max(value, endpoint) if value >= 0 else min(value, endpoint)
            axis.text(edge + (0.6 if value >= 0 else -0.6), i, f"{value:+.2f}%",
                      va="center", ha="left" if value >= 0 else "right", fontsize=10)
        else:
            axis.text(0.6, i, "Thiếu cặp đo hợp lệ", va="center", color="#BE185D", fontsize=10)
        values = times.loc[query]
        elapsed = [f"{values[s]:,.3f}" if s in values and pd.notna(values[s]) else "—"
                   for s in ["default", "adaptive"]]
        axis.text(1.02, i, " → ".join(elapsed), transform=axis.get_yaxis_transform(),
                  va="center", color="#334155", fontsize=10, clip_on=False)
    axis.text(1.02, 1.02, "Gốc → v4 (ms)", transform=axis.transAxes,
              fontsize=11, fontweight="bold", color="#334155")
    axis.set_yticks(y, [q.upper() for q in queries])
    axis.invert_yaxis()
    axis.set_xlabel("Giảm thời gian (%) · dương: nhanh hơn · âm: chậm hơn")
    axis.grid(axis="x", color="#E2E8F0", linewidth=0.7)
    axis.set_axisbelow(True)
    fig.suptitle(title, x=0.07, ha="left", fontsize=18, fontweight="bold")
    fig.text(0.07, 0.055,
             "Tím: giảm ≥5% và CI tỷ số trên 1 · xám: mức giảm nhỏ hoặc chưa rõ · hồng: chậm hơn",
             fontsize=10, color="#475569")
    fig.text(0.07, 0.025,
             "Trung vị thời gian thu đủ kết quả, gồm chi phí lựa chọn · CI bootstrap theo cặp 95% mang tính mô tả",
             fontsize=9, color="#64748B")
    fig.tight_layout(rect=(0, 0.09, 0.83, 0.94))
    for suffix in ["png", "svg"]:
        fig.savefig(folder / f"latency-changes.{suffix}", bbox_inches="tight")
    display(fig)
    plt.close(fig)


def decision_table(folder: Path) -> pd.DataFrame:
    """Expose real observations, decisions, sampling cost, and fallback reasons."""
    rows = []
    for record in read_runs(folder).to_dict("records"):
        if record["strategy"] != "adaptive" or record["status"] != "ok":
            continue
        for decision in record["decisions"]:
            features = decision.get("features")
            estimate = decision.get("join_estimate")
            rows.append(
                {
                    "Truy vấn": record["query"],
                    "Lượt": record["repetition"],
                    "Lọc trong bộ đọc": decision["decision"]["pushdown"],
                    "Căn cứ": "Thống kê hash join" if estimate else (features.get("metadata_kind") or "Mẫu quét") if features else "Giữ mặc định",
                    "Giữ lại trong mẫu (%)": 100
                    * features["sample_matches"]
                    / max(1, features["sample_rows"])
                    if features and features["sample_rows"] > 0
                    else np.nan,
                    "Giữ lại ước lượng (%)": 100
                    * decision["decision"].get("estimated_keep_fraction", np.nan)
                    if features or estimate
                    else np.nan,
                    "Dòng nhánh dựng (ước lượng)": estimate["build_rows"] if estimate else np.nan,
                    "Dòng nhánh dò (ước lượng)": estimate["probe_rows"] if estimate else np.nan,
                    "Miền khóa dò (ước lượng)": estimate["probe_distinct_keys"]
                    if estimate
                    else np.nan,
                    "Tầng gom nhóm trước join": estimate.get("aggregate_stages", 0)
                    if estimate
                    else np.nan,
                    "Chi phí lựa chọn (ms)": decision["selection_ms"],
                    "Lý do": decision["decision"]["reason"],
                    "Điều kiện": decision["predicate"],
                }
            )
    return pd.DataFrame(rows)


def show_decisions(folder: Path):
    """Keep the primary table readable, with all raw decisions available below."""
    frame = decision_table(folder)
    if frame.empty:
        display(HTML("<p>Không có phép quét đủ điều kiện cho bộ lựa chọn trong lượt chạy này.</p>"))
        return
    grouped = frame.groupby("Truy vấn", sort=True).agg(
        scans=("Lượt", "size"),
        enabled=("Lọc trong bộ đọc", "sum"),
        keep=("Giữ lại trong mẫu (%)", "median"),
        estimated_keep=("Giữ lại ước lượng (%)", "median"),
        selection=("Chi phí lựa chọn (ms)", "median"),
    )
    grouped.columns = [
        "Số quyết định",
        "Số lần bật",
        "Trong mẫu (%)",
        "Ước lượng (%)",
        "Lựa chọn/scan (ms)",
    ]
    display(
        grouped.style.format(
            {"Trong mẫu (%)": "{:.3f}", "Ước lượng (%)": "{:.3f}", "Lựa chọn/scan (ms)": "{:.3f}"},
            na_rep="—",
        )
    )
    display(
        HTML(
            "<details><summary>Xem đầy đủ quyết định, điều kiện và lý do</summary>"
            + frame.to_html(index=False, escape=True)
            + "</details>"
        )
    )


def comparison(folder: Path) -> pd.DataFrame:
    """Show every comparable query, including regressions, with selection overhead."""
    stats = summary(folder)
    pivot = stats.pivot(index="query", columns="strategy", values="median_ms")
    if not {"default", "adaptive"}.issubset(pivot.columns):
        return pd.DataFrame()
    table = pivot[["default", "adaptive"]].dropna().copy()
    table.columns = ["DataFusion gốc (ms)", "Bộ lựa chọn (ms)"]
    table["Tỷ số tốc độ (×)"] = table.iloc[:, 0] / table.iloc[:, 1]
    table["Thay đổi thời gian (%)"] = 100 * (table.iloc[:, 1] / table.iloc[:, 0] - 1)
    table["Chi phí đo tại scan (ms)"] = stats[stats.strategy.eq("adaptive")].set_index("query")[
        "selection_ms"
    ]
    intervals = paired_speedups(folder).set_index("query")
    table["CI 95% thấp"] = intervals.ci_low
    table["CI 95% cao"] = intervals.ci_high
    display(
        table.style.format("{:.3f}").set_caption(
            "Toàn bộ truy vấn so sánh được · tỷ số >1 nhanh hơn · thay đổi âm là giảm thời gian"
        )
    )
    table.to_csv(folder / "comparison.csv")
    return table


def show_resources(folder: Path):
    """Do not equate the PostgreSQL client's RSS with database-server memory."""
    frame = read_runs(folder)
    good = frame[frame.status.eq("ok")]
    grouped = good.groupby("strategy").agg(
        worker_rss_mib=("peak_worker_rss_mib", "median"),
        process_wall_ms=("process_wall_ms", "median"),
    )
    display(
        grouped.round(2).style.set_caption(
            "RSS worker lấy mẫu 10ms · PostgreSQL chỉ đo client · wall time gồm khởi động process"
        )
    )


def scan_metrics(folder: Path, query: str):
    """Compare actual reader counters without interpreting CPU totals as wall time."""
    rows = []
    for strategy in ["default", "adaptive"]:
        prefix = f"{query}-{strategy}-"
        files = list((folder / "plans").glob(f"{prefix}*.json"))
        if not files:
            continue
        latest = max(files, key=lambda p: int(p.stem.removeprefix(prefix)))
        result = json.loads(latest.read_text())
        for line in result["physical_plan"].splitlines():
            if "DataSourceExec:" not in line:
                continue
            _, _, metric_text = line.partition(", metrics=[")
            counters = dict(re.findall(r"(\w+)=([^,\]]+)", metric_text))
            projection = re.search(r"projection=(\[[^\]]*\])", line)
            rows.append(
                {
                    "Phương án": LABELS[strategy],
                    "Cột đầu ra của scan": projection[1] if projection else "—",
                    "Dòng ra": counters.get("output_rows", "—"),
                    "Byte quét": counters.get("bytes_scanned", "—"),
                    "Giữ lại ở reader": counters.get("pushdown_rows_matched", "—"),
                    "Loại ở reader": counters.get("pushdown_rows_pruned", "—"),
                }
            )
    if rows:
        display(
            pd.DataFrame(rows).style.set_caption(
                "Counters thực đo ở reader · số có thể được engine làm tròn · cùng một lượt cuối"
            )
        )


def plans(folder: Path, query: str):
    """Readable operator trees first, untouched full engine output on demand.

    Repeated file ranges and pruning formulas make large plans hard to compare.
    The compact view omits those diagnostics and retains selected real metrics.
    Full text is preserved below each panel, including every omitted field.
    """
    panels = []
    for strategy in ["default", "adaptive", "duckdb", "postgres"]:
        prefix = f"{query}-{strategy}-"
        files = list((folder / "plans").glob(f"{prefix}*.json"))
        if not files:
            continue
        latest = max(files, key=lambda p: int(p.stem.removeprefix(prefix)))
        result = json.loads(latest.read_text())
        full_text = result["physical_plan"]
        compact = []
        wanted = {"output_rows", "bytes_scanned", "pushdown_rows_matched", "pushdown_rows_pruned"}
        for line in full_text.splitlines():
            body, _, metrics = line.partition(", metrics=[")
            if "DataSourceExec:" in body:
                body = re.sub(r"file_groups=\{.*?\}, ", "", body)
                body = body.split(", pruning_predicate=", 1)[0]
            selected = [
                f"{key}={value}"
                for key, value in re.findall(r"(\w+)=([^,\]]+)", metrics)
                if key in wanted
            ]
            compact.append(body + ("  [" + ", ".join(selected) + "]" if selected else ""))
        text = html.escape("\n".join(compact))
        panels.append(
            f'<div style="flex:1;min-width:420px"><h3 style="color:{COLORS[strategy]}">{LABELS[strategy]}</h3>'
            f'<pre style="white-space:pre-wrap;background:#F8FAFC;color:#0F172A;padding:16px;'
            f'border:1px solid #CBD5E1;font-size:12px">{text}</pre>'
            f"<details><summary>Toàn bộ kế hoạch gốc và metrics</summary>"
            f'<pre style="white-space:pre-wrap;background:#F8FAFC;color:#0F172A;padding:14px;'
            f'font-size:11px">{html.escape(full_text)}</pre></details></div>'
        )
    display(
        HTML(
            "<p>Cây rút gọn giữ toán tử và metrics chính. Mở bên dưới để xem đầy đủ. "
            'Metrics của engine có thể làm tròn số.</p><div style="display:flex;gap:18px;flex-wrap:wrap">'
            + "".join(panels)
            + "</div>"
        )
    )


def architecture():
    """Vector overview plus the two decision routes actually implemented in Rust."""
    boxes = [
        (20, "SQL", "Câu truy vấn", "#F1F5F9"),
        (235, "DataFusion", "Lập kế hoạch", "#DCFCE7"),
        (450, "Cost model", "Ước lượng và chọn", "#EDE9FE"),
        (665, "Parquet scan", "Đọc và thực thi", "#DCFCE7"),
    ]
    parts = []
    for x, title, subtitle, color in boxes:
        parts.append(
            f'<rect x="{x}" y="25" width="190" height="85" rx="10" fill="{color}" stroke="#94A3B8"/>'
            f'<text x="{x + 95}" y="60" text-anchor="middle" font-size="18" font-weight="bold">{title}</text>'
            f'<text x="{x + 95}" y="87" text-anchor="middle" font-size="13">{subtitle}</text>'
        )
        if x < 665:
            parts.append(
                f'<path d="M{x + 190} 67h22" stroke="#64748B" stroke-width="2" marker-end="url(#arrow)"/>'
            )
    display(
        SVG(
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 880 135" style="font-family:Arial,Helvetica,sans-serif;color:#0F172A">'
            '<defs><marker id="arrow" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0 0L6 3L0 6" fill="#64748B"/></marker></defs>'
            + "".join(parts)
            + "</svg>"
        )
    )
    # All coordinates are fixed in an SVG viewBox; notebook exports remain sharp.
    display(
        SVG("""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 390"
      style="font-family:Arial,Helvetica,sans-serif;fill:#1E293B">
      <defs><marker id="route-arrow" markerWidth="7" markerHeight="7" refX="6" refY="3.5"
       orient="auto"><path d="M0 0L7 3.5L0 7" fill="#64748B"/></marker></defs>
      <rect x="1" y="1" width="998" height="388" rx="14" fill="#FAFAFC" stroke="#DDD6FE"/>
      <text x="25" y="35" font-size="20" font-weight="bold">Bên trong PhysicalOptimizerRule của dự án</text>
      <rect x="25" y="60" width="410" height="104" rx="9" fill="#EDE9FE"/>
      <text x="42" y="86" font-size="16" font-weight="bold">A. Điều kiện tĩnh trong WHERE</text>
      <text x="42" y="111" font-size="13">Metadata → kiểm tra khả năng bù chi phí probe</text>
      <text x="42" y="136" font-size="13">Mẫu cột lọc → tỷ lệ giữ lại, độ rải rác, chi phí</text>
      <rect x="25" y="184" width="410" height="104" rx="9" fill="#E0F2F1"/>
      <text x="42" y="210" font-size="16" font-weight="bold">B. Bộ lọc động từ hash join</text>
      <text x="42" y="235" font-size="13">Thống kê join và toán tử phía sau scan</text>
      <text x="42" y="260" font-size="13">Ước lượng dữ liệu và công việc tránh được</text>
      <path d="M435 112H468V172H495" fill="none" stroke="#64748B"
       stroke-width="2" marker-end="url(#route-arrow)"/>
      <path d="M435 236H468V172H495" fill="none" stroke="#64748B"
       stroke-width="2" marker-end="url(#route-arrow)"/>
      <rect x="500" y="123" width="215" height="99" rx="9" fill="#7C3AED"/>
      <text x="607" y="151" text-anchor="middle" font-size="16" font-weight="bold" fill="white">So sánh chi phí</text>
      <text x="607" y="179" text-anchor="middle" font-size="13" fill="white">Có đủ biên lợi ích?</text>
      <text x="607" y="202" text-anchor="middle" font-size="12" fill="white">Ghi quyết định và lý do</text>
      <path d="M715 172H744V104H772" fill="none" stroke="#64748B"
       stroke-width="2" marker-end="url(#route-arrow)"/>
      <path d="M715 172H744V250H772" fill="none" stroke="#64748B"
       stroke-width="2" marker-end="url(#route-arrow)"/>
      <rect x="779" y="65" width="195" height="79" rx="9" fill="#DCFCE7"/>
      <text x="876" y="91" text-anchor="middle" font-size="14" font-weight="bold">Bật pushdown</text>
      <text x="876" y="116" text-anchor="middle" font-size="12">Lọc khi đọc Parquet</text>
      <rect x="779" y="211" width="195" height="79" rx="9" fill="#F1F5F9" stroke="#CBD5E1"/>
      <text x="876" y="237" text-anchor="middle" font-size="14" font-weight="bold">Giữ mặc định</text>
      <text x="876" y="262" text-anchor="middle" font-size="12">Lọc sau khi đọc</text>
      <text x="25" y="326" font-size="13" font-weight="bold">Tính đúng: giữ điều kiện SQL và điều kiện nối bắt buộc.</text>
      <text x="25" y="352" font-size="13">Thiếu thông tin hoặc nguồn không hỗ trợ → giữ kế hoạch. Chi phí lựa chọn được tính vào thời gian đo.</text>
      <text x="25" y="376" font-size="12" fill="#64748B">Các mũi tên thể hiện quyết định trước thực thi, không phải chuyển chiến lược giữa chừng.</text>
    </svg>""")
    )
