"""E1 - Serial baseline: one process, plain Python. Same input as every other version."""
import argparse
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sentiment_common import load_reviews, report, score_chunk_live  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    t0 = time.perf_counter()
    counts = score_chunk_live("serial", 0, texts)   # = count_labels(texts) (+ live events)
    report("serial", 1, len(texts), counts, time.perf_counter() - t0,
           nodes=[socket.gethostname()])


if __name__ == "__main__":
    main()
