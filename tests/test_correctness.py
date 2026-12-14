"""E2 - Correctness: serial result must EXACTLY equal MPI, Ray and Spark results.

  python tests/test_correctness.py [--data data/sample/reviews_sample.csv] [--workers 2]
Prints PASS / FAIL per version and exits with code 1 if anything fails.
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from runner import command  # noqa: E402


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

    serial = run(command("serial", 1, a.data))
    ref = (serial["pos"], serial["neg"], serial["neu"])
    print(f"serial   : pos={ref[0]} neg={ref[1]} neu={ref[2]}  (n={serial['n']})")

    versions = {name: command(name, w, a.data) for name in ("mpi", "ray", "spark")}
    ok = True
    for name, cmd in versions.items():
        r = run(cmd)
        got = (r["pos"], r["neg"], r["neu"])
        status = "PASS" if got == ref and r["n"] == serial["n"] else "FAIL"
        ok &= status == "PASS"
        where = ",".join(r.get("nodes", []))
        print(f"{name:9}: pos={got[0]} neg={got[1]} neu={got[2]}  -> {status}   [{where}]")
    print("ALL PASS" if ok else "SOME FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
