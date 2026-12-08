"""E2 - Correctness: serial result must EXACTLY equal MPI, Ray and Spark results.

  python tests/test_correctness.py [--data data/sample/reviews_sample.csv] [--workers 2]
Prints PASS / FAIL per version and exits with code 1 if anything fails.
"""
import argparse
import json
import os
import subprocess
import sys

MPIRUN = os.environ.get("MPIRUN", "mpirun --allow-run-as-root --oversubscribe")


def run(cmd):
    out = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if out.returncode != 0:
        print(out.stderr[-1500:])
        raise SystemExit(f"command failed: {cmd}")
    return json.loads(out.stdout.strip().splitlines()[-1])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--workers", type=int, default=2)
    a = p.parse_args()
    w = a.workers

    serial = run(f"{sys.executable} src/serial/sentiment_serial.py --data {a.data}")
    ref = (serial["pos"], serial["neg"], serial["neu"])
    print(f"serial   : pos={ref[0]} neg={ref[1]} neu={ref[2]}  (n={serial['n']})")

    versions = {
        "mpi":   f"{MPIRUN} -n {w} {sys.executable} src/distributed/mpi/sentiment_mpi.py --data {a.data}",
        "ray":   f"{sys.executable} src/distributed/ray/sentiment_ray.py --data {a.data} --workers {w}",
        "spark": f"{sys.executable} src/distributed/spark/sentiment_spark.py --data {a.data} --workers {w}",
    }
    ok = True
    for name, cmd in versions.items():
        r = run(cmd)
        got = (r["pos"], r["neg"], r["neu"])
        status = "PASS" if got == ref and r["n"] == serial["n"] else "FAIL"
        ok &= status == "PASS"
        print(f"{name:9}: pos={got[0]} neg={got[1]} neu={got[2]}  -> {status}")
    print("ALL PASS" if ok else "SOME FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
