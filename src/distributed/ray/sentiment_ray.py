"""Ray version.

Local:    python src/distributed/ray/sentiment_ray.py --workers 4
Cluster:  same command inside the master container; RAY_ADDRESS=master:6379 makes
          it join the Ray cluster (head on master, one Ray node per container).

We start one Ray *actor* per worker (each actor needs 1 CPU and every container
offers 1 CPU, so the N actors land on N different containers). The reviews are
cut into many small chunks and handed out with an ActorPool: whichever actor
is free gets the next chunk, so Ray balances the load for us.
"""
import argparse
import os
import socket
import sys
import time
from pathlib import Path

import ray
from ray.util import ActorPool

SRC = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, SRC)
from sentiment_common import load_reviews, merge_counts, report  # noqa: E402


@ray.remote(num_cpus=1)
class Scorer:
    def __init__(self):
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        self.analyzer = SentimentIntensityAnalyzer()   # built once per worker

    def host(self):
        return socket.gethostname()

    def score(self, chunk_id, texts):
        from sentiment_common import score_chunk_live
        return score_chunk_live("ray", chunk_id, texts, self.analyzer)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--workers", type=int, default=2)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    env = {"PYTHONPATH": SRC}
    for var in ("EVENTS_URL", "RUN_ID"):
        if os.environ.get(var):
            env[var] = os.environ[var]
    if os.environ.get("RAY_ADDRESS"):            # cluster mode (docker compose)
        ray.init(address=os.environ["RAY_ADDRESS"], logging_level="ERROR",
                 log_to_driver=False, runtime_env={"env_vars": env})
    else:                                        # local mode
        ray.init(num_cpus=args.workers, include_dashboard=False, logging_level="ERROR",
                 log_to_driver=False, runtime_env={"env_vars": env})

    # start the workers BEFORE the clock (like mpirun starts its ranks before t0)
    actors = [Scorer.options(scheduling_strategy="SPREAD").remote() for _ in range(args.workers)]
    hosts = ray.get([a.host.remote() for a in actors])

    t0 = time.perf_counter()
    n_chunks = args.workers * 4          # more chunks than workers = better balance
    chunks = [texts[i::n_chunks] for i in range(n_chunks)]
    pool = ActorPool(actors)
    total = {"pos": 0, "neg": 0, "neu": 0}
    for part in pool.map_unordered(lambda a, job: a.score.remote(*job), list(enumerate(chunks))):
        total = merge_counts(total, part)
    elapsed = time.perf_counter() - t0

    report("ray", args.workers, len(texts), total, elapsed, nodes=hosts)
    ray.shutdown()


if __name__ == "__main__":
    main()
