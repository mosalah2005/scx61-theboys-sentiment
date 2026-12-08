"""PySpark version. Run with:  python src/distributed/spark/sentiment_spark.py --workers 4

The reviews become an RDD with one partition per worker core; Spark runs one
task per partition and merges the partial counts with reduce().
Note: here Spark is in local[N] mode (N cores in one container).
"""
import argparse
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from sentiment_common import count_labels, load_reviews, merge_counts, report  # noqa: E402


def score_partition(texts):
    # imported inside so every Spark Python worker can find it
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from sentiment_common import count_labels as cl
    yield cl(list(texts))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--workers", type=int, default=2)
    args = p.parse_args()

    texts = load_reviews(args.data, args.limit)
    # Spark's Python workers are new processes: tell them where `sentiment_common` lives
    os.environ["PYTHONPATH"] = str(Path(__file__).resolve().parents[2])
    spark = (SparkSession.builder.master(f"local[{args.workers}]")
             .appName("sentiment").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    t0 = time.perf_counter()
    rdd = spark.sparkContext.parallelize(texts, args.workers * 4)
    total = rdd.mapPartitions(score_partition).reduce(merge_counts)
    elapsed = time.perf_counter() - t0

    report("spark", args.workers, len(texts), total, elapsed)
    spark.stop()


if __name__ == "__main__":
    main()
