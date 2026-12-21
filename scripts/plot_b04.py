import argparse
import csv
import math
import os
import sys


def _parse_finite_float(val):
    if val is None or str(val).strip() == "":
        return None
    fval = float(val)
    return fval if math.isfinite(fval) else None


def _load_summary(csv_path):
    rows = []
    with open(csv_path, "r", encoding="utf-8") as cf:
        reader = csv.DictReader(cf)
        for r in reader:
            if "runs_ok" in r and str(r["runs_ok"]).strip() != "":
                if int(r["runs_ok"]) <= 0:
                    continue
            mean_val = _parse_finite_float(r.get("mean_sec"))
            if mean_val is None:
                continue
            rows.append({
                "workload": r["workload"],
                "workers": int(r["workers"]),
                "mean_sec": mean_val,
                "speedup": _parse_finite_float(r.get("speedup")),
                "efficiency_pct": _parse_finite_float(r.get("efficiency_pct")),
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
        print("No valid measured summary rows to plot.")
        sys.exit(1)

    os.makedirs(args.output_dir, exist_ok=True)
    by_workload = {}
    for r in rows:
        by_workload.setdefault(r["workload"], []).append(r)

    all_workers = sorted({r["workers"] for r in rows})
    title_tag = "Local Mode" if args.mode == "local" else "Distributed Cluster (Azure Hybrid)"

    plt.figure(figsize=(8, 5))
    for wl, items in sorted(by_workload.items()):
        items = sorted(items, key=lambda x: x["workers"])
        plt.plot([x["workers"] for x in items], [x["mean_sec"] for x in items], marker="o", label=wl)
    plt.title(f"B-04 Execution Time vs Workers ({title_tag})")
    plt.xlabel("Workers")
    plt.ylabel("Mean Execution Time (s)")
    plt.xticks(all_workers)
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_time.png"), dpi=150)
    plt.close()

    speedup_series = [
        (wl, sorted([x for x in items if x["speedup"] is not None], key=lambda x: x["workers"]))
        for wl, items in sorted(by_workload.items())
    ]
    speedup_series = [(wl, items) for wl, items in speedup_series if items]
    if speedup_series:
        sp_workers = sorted({x["workers"] for _, items in speedup_series for x in items})
        plt.figure(figsize=(8, 5))
        plt.plot(sp_workers, sp_workers, linestyle="--", color="gray", label="Ideal Linear (Reference: y=x)")
        for wl, items in speedup_series:
            plt.plot([x["workers"] for x in items], [x["speedup"] for x in items], marker="o", label=wl)
        plt.title(f"B-04 Speedup vs Workers ({title_tag})")
        plt.xlabel("Workers")
        plt.ylabel("Speedup (T1 / Tn)")
        plt.xticks(sp_workers)
        plt.grid(True, linestyle="--", alpha=0.5)
        plt.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_speedup.png"), dpi=150)
        plt.close()
    else:
        print("Skipping speedup chart: no measured baseline/speedup points available.")

    eff_series = [
        (wl, sorted([x for x in items if x["efficiency_pct"] is not None], key=lambda x: x["workers"]))
        for wl, items in sorted(by_workload.items())
    ]
    eff_series = [(wl, items) for wl, items in eff_series if items]
    if eff_series:
        eff_workers = sorted({x["workers"] for _, items in eff_series for x in items})
        plt.figure(figsize=(8, 5))
        for wl, items in eff_series:
            plt.plot([x["workers"] for x in items], [x["efficiency_pct"] for x in items], marker="o", label=wl)
        plt.title(f"B-04 Parallel Efficiency vs Workers ({title_tag})")
        plt.xlabel("Workers")
        plt.ylabel("Efficiency (%)")
        plt.xticks(eff_workers)
        plt.grid(True, linestyle="--", alpha=0.5)
        plt.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(args.output_dir, f"b04_{args.mode}_efficiency.png"), dpi=150)
        plt.close()
    else:
        print("Skipping efficiency chart: no measured efficiency points available.")

    print(f"Generated B-04 charts for {args.mode} in {args.output_dir}/")


if __name__ == "__main__":
    main()
