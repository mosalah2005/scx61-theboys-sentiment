"""MPI version.

Local:    mpirun -n 4 python src/distributed/mpi/sentiment_mpi.py
Cluster:  mpirun -n 4 --hostfile docker/hostfile python src/distributed/mpi/sentiment_mpi.py
          (one rank per container: master, worker1, worker2, worker3; started over SSH)

Rank 0 (on the master container) reads the file and SPLITS the reviews with
comm.scatter, which sends each chunk over the network to its rank.
Every rank (including rank 0) scores its own chunk.
comm.reduce adds the partial counts on rank 0, which prints the result.
"""
import argparse
import sys
import time
from pathlib import Path

from mpi4py import MPI

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from sentiment_common import load_reviews, merge_counts, report, score_chunk_live  # noqa: E402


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

    my_chunk = comm.scatter(chunks, root=0)               # master -> workers (network)
    my_counts = score_chunk_live("mpi", rank, my_chunk)  # each rank works alone
    total = comm.reduce(my_counts, op=merge_op, root=0)   # workers -> master (network)

    comm.Barrier()
    elapsed = time.perf_counter() - t0
    hosts = comm.gather(MPI.Get_processor_name(), root=0)   # which container ran each rank
    if rank == 0:
        report("mpi", size, n, total, elapsed, nodes=hosts)


def merge_op(a, b):
    return merge_counts(a, b)


if __name__ == "__main__":
    main()
