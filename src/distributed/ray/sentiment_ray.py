"""Ray version. Run with:  python src/distributed/ray/sentiment_ray.py --workers 4

We cut the reviews into chunks and submit one Ray *task* per chunk.
Ray's scheduler decides which worker runs which task (we do not).
"""
import argparse
import sys
import time
from pathlib import Path

import ray

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from sentiment_common import count_labels, load_reviews, merge_counts, report  # noqa: E402


@ray.remote
def score_chunk(texts):
    return count_labels(texts)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--workers", type=int, default=2)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    ray.init(num_cpus=args.workers, include_dashboard=False, logging_level="ERROR",
             runtime_env={"env_vars": {"PYTHONPATH": str(Path(__file__).resolve().parents[2])}})

    t0 = time.perf_counter()
    n_chunks = args.workers * 4          # more chunks than workers = better balance
    chunks = [texts[i::n_chunks] for i in range(n_chunks)]
    partials = ray.get([score_chunk.remote(c) for c in chunks])
    total = {"pos": 0, "neg": 0, "neu": 0}
    for part in partials:
        total = merge_counts(total, part)
    elapsed = time.perf_counter() - t0

    report("ray", args.workers, len(texts), total, elapsed)
    ray.shutdown()


if __name__ == "__main__":
    main()
