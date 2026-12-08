# Distributed Sentiment Analysis of Product Reviews: MPI vs Ray vs Spark on Docker

**One-line pitch:** the same VADER sentiment job on product reviews, written 4 times (serial, MPI, Ray, Spark) and measured: TODO (add your number, e.g. "X× faster on 4 workers").

## 2. Team
- Mohamed Salah Abdelfattah Mahmoud (@TODO)
- Mohamed Emad Ahmed Saleh (@TODO)

SCx61 Distributed Computing, BFCAI Benha University, Fall 2026.

## 3. Demo
Video: TODO (3-5 min link) · Screenshot: `docs/screenshots/`

## 4. The problem
A company must analyse hundreds of thousands of customer reviews every night. One process is too slow, and each distributed tool needs a different amount of code. Which tool gives the same answer fastest with the least code?

## 5. Architecture
`docs/architecture.png` (TODO: draw it). Master reads the reviews and splits them into chunks; workers (separate processes inside the Docker container) classify each chunk with VADER; the partial counts (pos/neg/neu) go back to the master, which adds them.
- **MPI**: we split by hand: `comm.scatter` / `comm.reduce`.
- **Ray**: we submit one task per chunk; Ray's scheduler places them.
- **Spark**: an RDD with partitions; Spark schedules the tasks and `reduce()` merges.

## 6. Quick start
```bash
git clone https://github.com/<you>/scx61-theboys-sentiment.git && cd scx61-theboys-sentiment
docker compose up -d --build
make run      # serial + MPI + Ray + Spark on the sample
make test     # correctness: prints PASS / FAIL
make bench    # 1, 2, 4 workers x 3 runs -> benchmarks/results.csv + docs/speedup.png
docker compose down
```

## 7. Results
TODO: paste `benchmarks/summary.csv` as a table and add `docs/speedup.png`.

## 8. Correctness
`tests/test_correctness.py` runs serial, MPI, Ray and Spark on the same input and compares the counts exactly (integers). It prints PASS / FAIL per version.

## 9. What broke and how we fixed it
TODO: 3 lines + link to [`docs/FAILURE_LOG.md`](docs/FAILURE_LOG.md).

## 10. Limitations and next steps
TODO (be honest, e.g. Spark and Ray have start-up overhead; small inputs are slower than serial).

## 11. Tech stack
Python 3.12, Docker, mpi4py 4.1.2, Ray 2.61.0, PySpark 4.3.0, vaderSentiment 3.3.2 (see `requirements.txt`).

## 12. Acknowledgements
SCx61 Distributed Computing, BFCAI Benha University; instructor and TA (Nourhan). Dataset: Amazon Fine Food Reviews (Kaggle / Stanford SNAP). VADER: Hutto & Gilbert, ICWSM 2014.

## Our extension
Same sentiment job in **three** models (MPI, Ray, Spark) on the same reviews: identical counts (PASS), time for each, and lines of code for each (TODO: fill `wc -l` numbers).
