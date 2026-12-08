# Distributed Sentiment Analysis of Product Reviews: MPI vs Ray vs Spark on Docker

**One-line pitch:** the same VADER sentiment job on product reviews, written 4 times (serial, MPI, Ray, Spark) on one Docker cluster, giving identical counts, with time and lines of code compared. Measured result: TODO (add your number after `benchmarks`, e.g. "X× faster on 4 workers").

## 2. Team
- Mohamed Salah Abdelfattah Mahmoud ([@mosalah2005](https://github.com/mosalah2005))
- Mohamed Emad Ahmed Saleh (@TODO)

SCx61 Distributed Computing, BFCAI Benha University, Fall 2026.

## 3. Demo
Video: TODO (3-5 min link) · Screenshot: `docs/screenshots/`

## 4. The problem
A company must analyse hundreds of thousands of customer reviews every night. One process is too slow, and each distributed tool needs a different amount of code. Which tool gives the same answer fastest with the least code?

## 5. Architecture
`docs/architecture.png` (TODO: draw it). A master reads the reviews and splits them into chunks; workers (separate processes inside the Docker container) classify each chunk with VADER; the partial counts (pos / neg / neu) go back to the master, which adds them.
- **MPI**: we split the data by hand: `comm.scatter` sends chunks to the ranks and `comm.reduce` adds the counts.
- **Ray**: we submit one task per chunk; Ray's scheduler decides which worker runs which task.
- **Spark**: an RDD with partitions; Spark schedules one task per partition and `reduce()` merges the results.

## 6. Quick start
Works in PowerShell, Linux and macOS (needs Docker Desktop running).

```bash
git clone https://github.com/mosalah2005/scx61-theboys-sentiment.git
cd scx61-theboys-sentiment
docker compose up -d --build

# run the four versions on the 5,000-review sample
docker compose exec cluster python src/serial/sentiment_serial.py
docker compose exec cluster bash -c '$MPIRUN -n 2 python src/distributed/mpi/sentiment_mpi.py'
docker compose exec cluster python src/distributed/ray/sentiment_ray.py --workers 2
docker compose exec cluster python src/distributed/spark/sentiment_spark.py --workers 2

# correctness test (prints PASS / FAIL)
docker compose exec cluster python tests/test_correctness.py

# benchmark: 1, 2, 4 workers x 3 runs -> benchmarks/results.csv + docs/speedup.png
docker compose exec cluster bash benchmarks/run_benchmarks.sh

docker compose down
```
On Linux/macOS the shortcuts `make run`, `make test`, `make bench` do the same.

## 7. Results
TODO: paste `benchmarks/summary.csv` as a table (workers, time, speedup, efficiency) and add `docs/speedup.png`, plus 3 lines explaining why the speedup stops growing (start-up overhead, communication, data size).

## 8. Correctness
`tests/test_correctness.py` runs serial, MPI, Ray and Spark on the same input and compares the counts exactly (integers, not approximate). Our run on the 5,000-review sample:

```
serial   : pos=2645 neg=1123 neu=1232  (n=5000)
mpi      : pos=2645 neg=1123 neu=1232  -> PASS
ray      : pos=2645 neg=1123 neu=1232  -> PASS
spark    : pos=2645 neg=1123 neu=1232  -> PASS
ALL PASS
```
All versions use the same classifier and the same labelling rule (`src/sentiment_common.py`), so the counts must match exactly.

## 9. What broke and how we fixed it
TODO: 3 lines about the real bug you hit + link to [`docs/FAILURE_LOG.md`](docs/FAILURE_LOG.md).

## 10. Limitations and next steps
TODO (be honest). Ideas to check against your own results: Ray and Spark have start-up overhead, so on small inputs they can be slower than serial; the data here is a generated sample, the real Amazon dataset is the next step; Spark runs in `local[N]` mode inside one container, not on multiple machines.

## 11. Tech stack
Python 3.12, Docker, mpi4py 4.1.2, Ray 2.61.0, PySpark 4.3.0, vaderSentiment 3.3.2 (see `requirements.txt`).

## 12. Acknowledgements
SCx61 Distributed Computing, BFCAI Benha University; instructor and TA (Nourhan). Dataset: Amazon Fine Food Reviews (Kaggle / Stanford SNAP). VADER: Hutto & Gilbert, ICWSM 2014.

## Our extension
The same sentiment job written in **three** distributed models (MPI, Ray, Spark) on the same reviews: identical counts (PASS), the time for each, and the lines of code for each (TODO: fill the `wc -l` numbers for each file in `src/distributed/`).