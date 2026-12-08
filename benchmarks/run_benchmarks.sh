#!/usr/bin/env bash
# E3: 1, 2, 4 workers x 3 runs for MPI, Ray and Spark (+ serial).  Writes benchmarks/results.csv
# Default data: 200k generated reviews (or set BENCH_DATA=data/Reviews.csv for the real dataset).
set -e
cd "$(dirname "$0")/.."
export BENCH_DATA="${BENCH_DATA:-data/reviews_big.csv}"
if [ ! -f "$BENCH_DATA" ]; then
  python data/make_sample.py --n 200000 --out "$BENCH_DATA"
fi
python benchmarks/bench.py
python benchmarks/plot_speedup.py
