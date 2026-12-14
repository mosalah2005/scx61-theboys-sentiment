"""Runs every implementation with N workers several times and saves raw timings."""
import csv
import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from runner import command  # noqa: E402

DATA = os.environ.get("BENCH_DATA", "data/reviews_big.csv")
WORKERS = [int(x) for x in os.environ.get("BENCH_WORKERS", "1 2 4").split()]
RUNS = int(os.environ.get("BENCH_RUNS", "3"))


def run(cmd):
    out = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if out.returncode != 0:
        print(out.stderr[-1500:])
        raise SystemExit(f"failed: {cmd}")
    return json.loads(out.stdout.strip().splitlines()[-1])


def main():
    rows = []
    for r in range(1, RUNS + 1):
        res = run(command("serial", 1, DATA))
        rows.append(["serial", 1, r, res["n"], res["seconds"]])
        print("serial", 1, r, res["seconds"], flush=True)
    for impl in ("mpi", "ray", "spark"):
        for w in WORKERS:
            for r in range(1, RUNS + 1):
                res = run(command(impl, w, DATA))
                rows.append([impl, w, r, res["n"], res["seconds"]])
                print(impl, w, r, res["seconds"], flush=True)
    with open("benchmarks/results.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["impl", "workers", "run", "n", "seconds"])
        wr.writerows(rows)
    print("saved benchmarks/results.csv")


if __name__ == "__main__":
    main()
