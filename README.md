# Distributed Sentiment Analysis of Product Reviews: MPI vs Ray vs Spark on Docker

**One-line pitch:** the same VADER sentiment job on product reviews, written 4 times (serial, MPI, Ray, Spark) on a 4-container Docker cluster with a live web dashboard, giving identical counts, with time and lines of code compared. Measured result: **2.85× faster than serial with Ray and 2.58× with MPI on 4 workers (200,000 reviews)**, verified ALL PASS against the serial baseline.

## 2. Team
- Mohamed Salah Abdelfattah Mahmoud ([@mosalah2005](https://github.com/mosalah2005))
- Mohamed Emad Ahmed Saleh
- Galal Ayman Galal

SCx61 Distributed Computing, BFCAI Benha University, Fall 2026.

## 3. Demo
Screenshots: [`docs/screenshots/`](docs/screenshots/) · Slides: [`docs/slides.pdf`](docs/slides.pdf)

![Dashboard: MPI run on 4 containers](docs/screenshots/dashboard_mpi_result.png)

Live dashboard: http://localhost:8000 after `docker compose up -d --build` (see section 6).

## 4. The problem
A company must analyse hundreds of thousands of customer reviews every night. One process is too slow, and each distributed tool needs a different amount of code. Which tool gives the same answer fastest with the least code?

## 5. Architecture
![Architecture](docs/architecture.png)

The cluster is **4 Docker containers** on one private Docker network (`scx61-cluster`), all built from the same image and all mounting the project folder at `/app`:

| Container | Role | Services inside |
|-----------|------|-----------------|
| `master`  | coordinator + compute node | SSH, MPI rank 0, Ray **head**, Spark **master** + Spark worker, web dashboard (port 8000) |
| `worker1` | compute node | SSH, Ray worker node, Spark worker |
| `worker2` | compute node | SSH, Ray worker node, Spark worker |
| `worker3` | compute node | SSH, Ray worker node, Spark worker |

Each container offers **1 CPU** to every tool, so "N workers" means "N containers" (1 to 4). The master reads the reviews and splits them; the chunks travel over the Docker network to the workers, which classify them with VADER; the partial counts (pos / neg / neu) come back to the master, which adds them.
- **MPI**: `mpirun --hostfile docker/hostfile` starts one rank per container over SSH. We split the data by hand: `comm.scatter` sends one chunk to each rank and `comm.reduce` adds the counts.
- **Ray**: the script joins the Ray cluster (`RAY_ADDRESS=master:6379`) and starts one actor per container; an `ActorPool` hands out many small chunks to whichever actor is free (Ray balances the load).
- **Spark**: the job goes to the Spark standalone master (`spark://master:7077`) with `spark.cores.max=N`; the RDD's partitions become tasks on the executors in the containers, and `reduce()` merges the results.

The same scripts still run on a single machine without Docker (local mode) when these environment variables are not set.

**Web dashboard** (`web/`, FastAPI + plain HTML/JS): pick a tool, the number of workers and the data, press Run, and watch every chunk go **in** to a container and every result come **out**. Workers in all containers send small events to `POST /api/event` on the master (only when the dashboard starts the run, so benchmarks are not slowed down). It also has a *Run all 4 & check results match* button (the correctness test), a Benchmarks tab (speedup chart), a single-review analyzer and a run history.

```
              ┌──────────── master ────────────┐
 browser ──►  │ dashboard :8000   driver        │
              │ MPI rank 0 · Ray head · Spark M │
              └───┬────────────┬────────────┬───┘
     chunks IN ▼  │  ▲ results OUT (pos/neg/neu)
          ┌───────┴──┐ ┌───────┴──┐ ┌───────┴──┐
          │ worker1  │ │ worker2  │ │ worker3  │   rank 1..3 · Ray node · Spark worker
          └──────────┘ └──────────┘ └──────────┘
```

## 6. Quick start
Works in PowerShell, Linux and macOS (needs Docker Desktop running, with about 6 GB of memory for Docker).

```bash
git clone https://github.com/mosalah2005/scx61-theboys-sentiment.git
cd scx61-theboys-sentiment
docker compose up -d --build      # starts master, worker1, worker2, worker3
docker compose ps                 # 4 containers "Up"; wait ~30 s for Ray/Spark to connect
```

Open the dashboard: **http://localhost:8000** (the four pills at the top turn green when MPI, Ray and Spark see every container).

Or use the command line (all commands run inside the `master` container):

```bash
# the four versions on the 5,000-review sample, 4 workers = 4 containers
docker compose exec master python src/serial/sentiment_serial.py
docker compose exec master bash -c '$MPIRUN -n 4 --hostfile $MPI_HOSTFILE --bind-to none python src/distributed/mpi/sentiment_mpi.py'
docker compose exec master python src/distributed/ray/sentiment_ray.py --workers 4
docker compose exec master python src/distributed/spark/sentiment_spark.py --workers 4

# correctness test (prints PASS / FAIL and which containers did the work)
docker compose exec master python tests/test_correctness.py --workers 4

# benchmark: 1, 2, 4 workers x 3 runs -> benchmarks/results.csv + docs/speedup.png
docker compose exec master bash benchmarks/run_benchmarks.sh

docker compose down
```
On Linux/macOS the shortcuts `make up`, `make run`, `make test`, `make bench`, `make down` do the same.

## 7. Results
200,000 generated reviews (`data/reviews_big.csv`), 1, 2 and 4 workers × 3 runs each, median time (`benchmarks/results.csv` → `benchmarks/summary.csv`). Speedup = T(1 worker) / T(N workers), efficiency = speedup / N. Serial baseline: **19.20 s**. Machine: one Windows laptop, Docker Desktop running all 4 containers, on the charger with no other programs open.

| Tool | Workers | Time (s) | Speedup | Efficiency | vs serial |
|------|--------:|---------:|--------:|-----------:|----------:|
| MPI   | 1 | 19.23 | 1.00× | 100% | 1.00× |
| MPI   | 2 | 11.19 | 1.72× |  86% | 1.72× |
| MPI   | 4 |  7.44 | 2.58× |  65% | **2.58×** |
| Ray   | 1 | 19.20 | 1.00× | 100% | 1.00× |
| Ray   | 2 | 10.98 | 1.75× |  87% | 1.75× |
| Ray   | 4 |  6.74 | 2.85× |  71% | **2.85×** |
| Spark | 1 | 21.59 | 1.00× | 100% | 0.89× |
| Spark | 2 | 12.90 | 1.67× |  84% | 1.49× |
| Spark | 4 | 10.56 | 2.05× |  51% | 1.82× |

![Speedup](docs/speedup.png)

**Why it is not 4× with 4 workers:**
1. **The containers share one laptop.** The 4 containers are not 4 computers: they share the laptop's cores, memory and the Docker Desktop virtual machine, together with Windows and Docker itself, so 4 workers never get 4 full free cores (efficiency drops from ~86% at 2 workers to 65-71% at 4).
2. **Overhead that does not shrink:** splitting the 200,000 reviews, sending them to the containers, starting the tasks and merging the counts cost the same no matter how many workers do the work. Spark pays the most (JVM, Python worker processes, task scheduling): even with 1 worker it is 2.4 s slower than serial, and at 4 workers its efficiency is only 51%.
3. **Static vs dynamic split:** MPI gives each rank one fixed quarter of the data, so it always waits for the slowest container; Ray hands out 4× more, smaller chunks to whichever worker is free, so a slow container hurts less. That is why Ray (6.74 s) beats MPI (7.44 s) at 4 workers.

**Lesson from measuring:** our first benchmark on the laptop (on battery, with the browser and other programs open) gave impossible numbers: serial 68 s but Ray with 1 worker sometimes 20 s, and a "9×" speedup with 4 workers. We re-ran it on the charger with nothing else open and got the stable numbers above (3 runs within about ±0.5 s).

Times shown on the dashboard are a bit higher, because there each worker also sends live events; the benchmark runs without them.

## 8. Correctness
`tests/test_correctness.py` runs serial, MPI, Ray and Spark on the same input and compares the counts exactly (integers, not approximate). Our run on the 5,000-review sample:

```
serial   : pos=2645 neg=1123 neu=1232  (n=5000)
mpi      : pos=2645 neg=1123 neu=1232  -> PASS   [master,worker1,worker2,worker3]
ray      : pos=2645 neg=1123 neu=1232  -> PASS   [master,worker1,worker2,worker3]
spark    : pos=2645 neg=1123 neu=1232  -> PASS   [master,worker1,worker2,worker3]
ALL PASS
```
All versions use the same classifier and the same labelling rule (`src/sentiment_common.py`), so the counts must match exactly.

## 9. What broke and how we fixed it
Our first 4-container benchmark showed **MPI with 2 workers slower than with 1** (12.1 s vs 11.6 s) while the counts were still correct. `mpirun --report-bindings` showed both ranks bound to **core 0**: OpenMPI pins ranks to a core by default, and our containers share the same host CPU, so both ranks ran on one core. Adding `--bind-to none` cut the 2-worker run from 12.06 s to 6.21 s with identical counts. Full debugging report (symptom, hypotheses, tests, fix, verification, AI use) and 3 smaller bugs: [`docs/FAILURE_LOG.md`](docs/FAILURE_LOG.md).

## 10. Limitations and next steps
- **Not 4 real machines:** the 4 containers run on one laptop and share its cores, so the speedup is limited by the laptop (2.85× at best with 4 workers). Next step: run the same compose file on 2-4 real machines (Docker Swarm or one container per PC).
- **Distribution does not always help:** Spark with 1 worker is slower than plain serial (21.6 s vs 19.2 s), and on the 5,000-review sample Spark needs several seconds against well under a second for serial, because its start-up and scheduling cost more than the work.
- **Generated data:** the reviews are generated with a fixed seed so everyone gets the same numbers; the real Amazon Fine Food Reviews set (`data/download.sh`, ~568k reviews) is the next step.
- **One simple classifier:** VADER is a rule-based model; a heavier model (e.g. a transformer) would make each review more expensive and distribution more useful.
- **No fault tolerance test yet:** next we want to kill a worker in the middle of a run and compare how MPI (the whole job fails), Ray and Spark (they retry the task) react.

## 11. Tech stack
Python 3.12, Docker Compose (4 containers), OpenMPI over SSH, mpi4py 4.1.2, Ray 2.61.0, PySpark 4.3.0, vaderSentiment 3.3.2, FastAPI + Uvicorn for the dashboard (see `requirements.txt`).

## 12. Acknowledgements
SCx61 Distributed Computing, BFCAI Benha University; instructor and TA (Nourhan). Dataset: Amazon Fine Food Reviews (Kaggle / Stanford SNAP). VADER: Hutto & Gilbert, ICWSM 2014.

## Our extension
The same sentiment job written in **three** distributed models (MPI, Ray, Spark) on the same reviews: identical counts (PASS), the time for each, and the lines of code for each. On top of that:
- a **real 4-container cluster**: MPI ranks started over SSH in 4 containers, a Ray cluster (head + 3 nodes) and a Spark standalone cluster (master + 4 workers), all from one `docker compose up`;
- a **live web dashboard** that shows every chunk going in to a container and every result coming out, runs the correctness check and the benchmark, and keeps a history of runs.

| Version | File | Lines (non-blank, non-comment) | Total lines |
|---------|------|------:|------:|
| Serial | `src/serial/sentiment_serial.py` | 20 | 26 |
| MPI    | `src/distributed/mpi/sentiment_mpi.py` | 42 | 58 |
| Ray    | `src/distributed/ray/sentiment_ray.py` | 61 | 78 |
| Spark  | `src/distributed/spark/sentiment_spark.py` | 72 | 92 |

Shared by all: `src/sentiment_common.py` (classifier, labelling rule, live events). MPI needs the least code but you split and merge the data yourself; Ray and Spark need more setup code but balance the load and retry failed tasks for you.