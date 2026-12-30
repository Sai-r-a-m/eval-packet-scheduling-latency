import argparse
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]


def load_observations(path):
    data = pd.read_csv(path, dtype={
        "offset": "int64",
        "initial_timestamp_ms": "int64",
        "kafka_create_timestamp_ms": "int64",
    })
    data["latency_ms"] = (
        data["kafka_create_timestamp_ms"] - data["initial_timestamp_ms"]
    )
    return data


def plot_results(data, output):
    frequency = data["latency_ms"].value_counts().sort_index()
    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.8), constrained_layout=True)
    fig.suptitle(f"Packet scheduling latency | {len(data)} observations")
    axes[0].plot(data["offset"], data["latency_ms"], ".-", color="#285E82", lw=1, ms=3)
    axes[0].set(xlabel="Kafka offset", ylabel="Timestamp difference (ms)", title="Timestamp difference by offset")
    bars = axes[1].bar(frequency.index, frequency.values, color="#23796A", width=.55)
    axes[1].bar_label(bars, padding=3)
    axes[1].set(xlabel="Timestamp difference (ms)", ylabel="Number of packets", title="Observed frequency")
    axes[1].set_xticks(frequency.index)
    axes[1].set_ylim(0, frequency.max() * 1.2)
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", alpha=.18)
        ax.set_axisbelow(True)
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=170, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description="Recalculate the historical packet timestamp differences.")
    parser.add_argument("--input", type=Path, default=ROOT / "data" / "packet_timestamps.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "results" / "latency_distribution.png")
    args = parser.parse_args()
    data = load_observations(args.input)
    latency = data["latency_ms"]
    print(f"Observations: {len(latency)}")
    print(latency.value_counts().sort_index().to_string())
    print(f"Mean: {latency.mean():.2f} ms")
    print(f"Median: {latency.median():.2f} ms")
    print(f"Maximum: {latency.max()} ms")
    plot_results(data, args.output)


if __name__ == "__main__":
    main()
