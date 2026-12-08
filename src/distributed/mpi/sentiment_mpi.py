"""MPI version. Run with:  mpirun -n 4 python src/distributed/mpi/sentiment_mpi.py

Rank 0 (master) reads the file and SPLITS the reviews with comm.scatter.
Every rank (including rank 0) scores its own chunk.
comm.reduce adds the partial counts on rank 0, which prints the result.
"""
import argparse
import sys
import time
from pathlib import Path

from mpi4py import MPI

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from sentiment_common import count_labels, load_reviews, merge_counts, report  # noqa: E402


def main():
    comm = MPI.COMM_WORLD
    rank, size = comm.Get_rank(), comm.Get_size()

    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/sample/reviews_sample.csv")
    p.add_argument("--limit", type=int, default=None)
    args = p.parse_args()

    chunks, n = None, 0
    if rank == 0:
        texts = load_reviews(args.data, args.limit)
        n = len(texts)
        # split into `size` nearly equal chunks (one per rank)
        chunks = [texts[i::size] for i in range(size)]

    comm.Barrier()                       # everyone starts the clock together
    t0 = time.perf_counter()

    my_chunk = comm.scatter(chunks, root=0)          # master -> workers
    my_counts = count_labels(my_chunk)               # each rank works alone
    total = comm.reduce(my_counts, op=merge_op, root=0)  # workers -> master

    comm.Barrier()
    elapsed = time.perf_counter() - t0
    if rank == 0:
        report("mpi", size, n, total, elapsed)


def merge_op(a, b):
    return merge_counts(a, b)


if __name__ == "__main__":
    main()
