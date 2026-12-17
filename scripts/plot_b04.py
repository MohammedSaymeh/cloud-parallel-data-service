import argparse
import csv
import os
import sys


def _load_summary(csv_path):
    rows = []
    with open(csv_path, "r", encoding="utf-8") as cf:
        reader = csv.DictReader(cf)
        for r in reader:
            rows.append({
                "workload": r["workload"],
                "workers": int(r["workers"]),
                "mean_sec": float(r["mean_sec"]),
                "speedup": float(r["speedup"]) if r["speedup"] != "" else None,
                "efficiency_pct": float(r["efficiency_pct"]) if r["efficiency_pct"] != "" else None,
            })
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--summary-csv", required=True)
    parser.add_argument("--mode", choices=["local", "cluster"], required=True)
    parser.add_argument("--output-dir", default="benchmarks")
    args = parser.parse_args()

    try:
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed. Run: pip install matplotlib")
        sys.exit(1)

    if not os.path.exists(args.summary_csv):
        print(f"Summary file not found: {args.summary_csv}")
        sys.exit(1)

    rows = _load_summary(args.summary_csv)
    if not rows:
        print("No summary rows to plot.")
        sys.exit(1)

    os.makedirs(args.output_dir, exist_ok=True)
    by_workload = {}
    for r in rows:
        by_workload.setdefault(r["workload"], []).append(r)

    title_tag = "Local Mode" if args.mode == "local" else "Distributed Cluster"

    plt.figure(figsize=(8, 5))
    for wl, items in sorted(by_workload.items()):
        items = sorted(items, key=lambda x: x["workers"])
        plt.plot([x["workers"] for x in items], [x["mean_sec"] for x in items], marker="o", label=wl)
    plt.title(f"B-04 Execution Time vs Workers ({title_tag})")
    plt.xlabel("Workers")
    plt.ylabel("Mean Execution Time (s)")
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_time.png"), dpi=150)
    plt.close()

    plt.figure(figsize=(8, 5))
    all_workers = sorted({r["workers"] for r in rows})
    plt.plot(all_workers, all_workers, linestyle="--", color="gray", label="Ideal Linear")
    for wl, items in sorted(by_workload.items()):
        items = sorted([x for x in items if x["speedup"] is not None], key=lambda x: x["workers"])
        if items:
            plt.plot([x["workers"] for x in items], [x["speedup"] for x in items], marker="o", label=wl)
    plt.title(f"B-04 Speedup vs Workers ({title_tag})")
    plt.xlabel("Workers")
    plt.ylabel("Speedup (T1 / Tn)")
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_speedup.png"), dpi=150)
    plt.close()

    plt.figure(figsize=(8, 5))
    for wl, items in sorted(by_workload.items()):
        items = sorted([x for x in items if x["efficiency_pct"] is not None], key=lambda x: x["workers"])
        if items:
            plt.plot([x["workers"] for x in items], [x["efficiency_pct"] for x in items], marker="o", label=wl)
    plt.title(f"B-04 Parallel Efficiency vs Workers ({title_tag})")
    plt.xlabel("Workers")
    plt.ylabel("Efficiency (%)")
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_efficiency.png"), dpi=150)
    plt.close()

    print(f"Generated B-04 charts for {args.mode} in {args.output_dir}/")


if __name__ == "__main__":
    main()