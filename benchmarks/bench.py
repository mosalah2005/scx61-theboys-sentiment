"""Runs every implementation with N workers several times and saves raw timings."""
import csv
import json
import os
import subprocess
import sys

DATA = os.environ.get("BENCH_DATA", "data/reviews_big.csv")
WORKERS = [int(x) for x in os.environ.get("BENCH_WORKERS", "1 2 4").split()]
RUNS = int(os.environ.get("BENCH_RUNS", "3"))
MPIRUN = os.environ.get("MPIRUN", "mpirun --allow-run-as-root --oversubscribe")
PY = sys.executable


def run(cmd):
    out = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if out.returncode != 0:
        print(out.stderr[-1500:])
        raise SystemExit(f"failed: {cmd}")
    return json.loads(out.stdout.strip().splitlines()[-1])


def commands(w):
    return {
        "mpi":   f"{MPIRUN} -n {w} {PY} src/distributed/mpi/sentiment_mpi.py --data {DATA}",
        "ray":   f"{PY} src/distributed/ray/sentiment_ray.py --data {DATA} --workers {w}",
        "spark": f"{PY} src/distributed/spark/sentiment_spark.py --data {DATA} --workers {w}",
    }


def main():
    rows = []
    for r in range(1, RUNS + 1):
        res = run(f"{PY} src/serial/sentiment_serial.py --data {DATA}")
        rows.append(["serial", 1, r, res["n"], res["seconds"]])
        print("serial", 1, r, res["seconds"], flush=True)
    for impl in ("mpi", "ray", "spark"):
        for w in WORKERS:
            for r in range(1, RUNS + 1):
                res = run(commands(w)[impl])
                rows.append([impl, w, r, res["n"], res["seconds"]])
                print(impl, w, r, res["seconds"], flush=True)
    with open("benchmarks/results.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["impl", "workers", "run", "n", "seconds"])
        wr.writerows(rows)
    print("saved benchmarks/results.csv")


if __name__ == "__main__":
    main()
