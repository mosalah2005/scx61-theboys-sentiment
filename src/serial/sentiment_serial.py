"""E1 - Serial baseline: one process, plain Python. Same input as every other version."""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sentiment_common import count_labels, load_reviews, report  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    t0 = time.perf_counter()
    counts = count_labels(texts)
    report("serial", 1, len(texts), counts, time.perf_counter() - t0)


if __name__ == "__main__":
    main()
