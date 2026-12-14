"""PySpark version.

Local:    python src/distributed/spark/sentiment_spark.py --workers 4     (local[4])
Cluster:  same command inside the master container; SPARK_MASTER_URL=spark://master:7077
          sends the job to the Spark standalone cluster (one Spark worker per container).

The reviews become an RDD with several partitions; Spark runs one task per
partition on the executors and merges the partial counts with reduce().
"""
import argparse
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

SRC = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, SRC)
from sentiment_common import load_reviews, merge_counts, report  # noqa: E402


def score_partition(index, texts):
    # runs on an executor (maybe in another container): import there
    sys.path.insert(0, SRC)
    import socket
    from sentiment_common import score_chunk_live
    counts = score_chunk_live("spark", index, list(texts))
    yield counts, socket.gethostname()


def build_session(workers):
    # Spark's Python workers are new processes: tell them where `sentiment_common` lives
    os.environ["PYTHONPATH"] = SRC
    master = os.environ.get("SPARK_MASTER_URL")
    b = (SparkSession.builder.appName("sentiment")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.executorEnv.PYTHONPATH", SRC))
    for var in ("EVENTS_URL", "RUN_ID"):
        if os.environ.get(var):
            b = b.config(f"spark.executorEnv.{var}", os.environ[var])
    if master:   # cluster: `workers` executors with 1 core each, spread over the containers
        b = (b.master(master)
             .config("spark.cores.max", str(workers))
             .config("spark.executor.cores", "1")
             .config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "512m"))
             .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "master"))
             .config("spark.ui.enabled", "false"))
    else:
        b = b.master(f"local[{workers}]").config("spark.ui.enabled", "false")
    return b.getOrCreate()


def wait_for_executors(sc, workers, timeout=60):
    """Standalone mode starts executors in the background; wait for them before the clock."""
    if not os.environ.get("SPARK_MASTER_URL"):
        return
    end = time.time() + timeout
    while time.time() < end:
        # getExecutorMemoryStatus includes the driver, hence the -1
        if sc._jsc.sc().getExecutorMemoryStatus().size() - 1 >= workers:
            return
        time.sleep(0.2)
    print(f"warning: only some executors started after {timeout}s", file=sys.stderr)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--workers", type=int, default=2)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    spark = build_session(args.workers)
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    wait_for_executors(sc, args.workers)

    t0 = time.perf_counter()
    rdd = sc.parallelize(texts, args.workers * 4)
    parts = rdd.mapPartitionsWithIndex(score_partition).cache()
    total = parts.map(lambda r: r[0]).reduce(merge_counts)
    elapsed = time.perf_counter() - t0
    hosts = parts.map(lambda r: r[1]).distinct().collect()   # after the clock

    report("spark", args.workers, len(texts), total, elapsed, nodes=hosts)
    spark.stop()


if __name__ == "__main__":
    main()
