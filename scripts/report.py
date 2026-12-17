"""Turn results/ from scripts/bench.sh into report.md and PNG charts.

python scripts/report.py results
"""

import csv
import gzip
import json
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def percentile(values: list[float], q: float) -> float:
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))]


def per_second(raw: Path) -> tuple[list[int], list[float], list[float], list[int]]:
    """p50/p95 latency and request count for each second of a k6 run."""
    buckets: dict[str, list[float]] = defaultdict(list)
    with gzip.open(raw, "rt") as f:
        for line in f:
            if '"http_req_duration"' not in line or '"Point"' not in line:
                continue
            point = json.loads(line)["data"]
            buckets[point["time"][:19]].append(point["value"])  # "YYYY-MM-DDTHH:MM:SS"
    seconds = sorted(buckets)[1:-1]  # the first and the last second are partial
    start = datetime.fromisoformat(seconds[0])
    return (
        [int((datetime.fromisoformat(s) - start).total_seconds()) for s in seconds],
        [percentile(buckets[s], 0.5) for s in seconds],
        [percentile(buckets[s], 0.95) for s in seconds],
        [len(buckets[s]) for s in seconds],
    )


def plot_load(results: Path, name: str) -> None:
    t, p50, p95, rps = per_second(results / f"{name}.raw.json.gz")
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.plot(t, p95, label="p95", color="#d1495b")
    ax.plot(t, p50, label="p50", color="#00798c")
    ax.set_xlabel("seconds")
    ax.set_ylabel("latency, ms")
    ax.grid(alpha=0.3)
    ax2 = ax.twinx()
    ax2.plot(t, rps, label="RPS", color="#999999", alpha=0.6, linewidth=1)
    ax2.set_ylabel("requests per second")
    ax2.set_ylim(0, max(rps) * 1.3)
    fig.legend(loc="upper right")
    ax.set_title(f"POST /events через nginx: {name}, задержка по секундам")
    fig.tight_layout()
    fig.savefig(results / f"{name}-latency.png", dpi=120)


def plot_chaos(results: Path) -> None:
    text = (results / "chaos-timeline.csv").read_text().splitlines()
    rows = list(csv.DictReader(text))
    t = [int(r["t"]) for r in rows]
    length = [int(r["stream_length"] or 0) for r in rows]
    in_ch = [int(r["rows_in_clickhouse"]) if r["rows_in_clickhouse"] else None for r in rows]
    up_at = next((int(r["t"]) for r in rows if r["phase"] == "up"), None)
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.plot(t, length, label="Redis stream length", color="#d1495b")
    ax.plot(
        t,
        [v if v is not None else float("nan") for v in in_ch],
        label="rows in ClickHouse",
        color="#00798c",
    )
    if up_at is not None:
        ax.axvline(up_at, color="#333", linestyle="--", linewidth=1)
        ax.text(up_at, max(length) * 0.95, " ClickHouse started", fontsize=9)
    ax.set_xlabel("seconds since ClickHouse was stopped")
    ax.set_ylabel("events")
    ax.grid(alpha=0.3)
    ax.legend(loc="center right")
    ax.set_title("1000 RPS while ClickHouse is down")
    fig.tight_layout()
    fig.savefig(results / "chaos.png", dpi=120)


def plot_capacity(results: Path, runs: list[dict]) -> None:
    target = [r["target_rps"] for r in runs]
    fig, ax = plt.subplots(figsize=(10, 4.5))
    for key, label, color in (
        ("p50_ms", "p50", "#00798c"),
        ("p95_ms", "p95", "#d1495b"),
        ("p99_ms", "p99", "#edae49"),
    ):
        ax.plot(target, [r[key] for r in runs], marker="o", label=label, color=color)
    ax.axhline(10, color="#333", linestyle="--", linewidth=1)
    ax.text(target[0], 11, " цель: p95 < 10 мс", fontsize=9)
    ax.set_yscale("log")
    ax.set_xlabel("заданная нагрузка, RPS")
    ax.set_ylabel("задержка, мс (log)")
    ax.grid(alpha=0.3, which="both")
    ax.legend()
    ax.set_title("POST /events через nginx: задержка от нагрузки")
    fig.tight_layout()
    fig.savefig(results / "capacity.png", dpi=120)


def row(label: str, r: dict) -> str:
    return (
        f"| {label} | {r['target_rps']} | {r['rps']} | {r['p50_ms']:.2f} | {r['p95_ms']:.2f} | "
        f"{r['p99_ms']:.2f} | {r['failed_rate'] * 100:.2f}% |"
    )


HEADER = [
    "| Сценарий | Цель, RPS | Факт, RPS | p50, мс | p95, мс | p99, мс | Ошибки |",
    "|---|---|---|---|---|---|---|",
]


def main(results: Path) -> None:
    def load(name: str) -> dict:
        return json.loads((results / f"{name}.json").read_text())

    capacity = sorted(
        (json.loads(f.read_text()) for f in results.glob("capacity-*.json")),
        key=lambda r: r["target_rps"],
    )
    inserts = load("inserts")
    restart = load("restart-consistency")
    chaos = load("chaos-consistency")
    plot_capacity(results, capacity)
    plot_load(results, "restart")
    plot_chaos(results)

    lines = [
        "### Очередь против прямой записи",
        "",
        *HEADER,
        row("Очередь + батчи", load("queue")),
        row("Прямой INSERT на запрос", load("direct")),
        "",
        f"INSERT-запросов в ClickHouse: очередь {inserts['queue_inserts']}, "
        f"прямая запись {inserts['direct_inserts']}; активных кусков в таблице прямой записи "
        f"после теста: {inserts['direct_active_parts']}.",
        "",
        "### Мощность",
        "",
        *HEADER,
        *(row("Очередь", r) for r in capacity),
        "",
        "### Без потерь",
        "",
        f"Перезапуск воркера под нагрузкой: принято {restart['accepted']}, "
        f"в ClickHouse {restart['in_clickhouse']}, догрузка {restart['drained_after_s']} с.",
        "",
        f"ClickHouse выключен: принято {chaos['accepted']}, в ClickHouse {chaos['in_clickhouse']}, "
        f"догружено через {chaos['recovered_after_s']} с после старта ClickHouse.",
    ]
    (results / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "results"))
