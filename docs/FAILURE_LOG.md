# Failure log

## Failure: MPI with 2 workers is not faster than 1 worker (both ranks run on the same CPU core)

- **Symptom**: the first full benchmark on the 4-container cluster (on our first test machine, a VM with 2 CPU cores; 200,000 reviews, `bash benchmarks/run_benchmarks.sh`) gave these raw times (`impl workers run seconds`):
  ```
  serial 1 1 11.05      mpi 1 1 11.61      mpi 2 1 12.12      mpi 4 1  6.85
  serial 1 2 10.98      mpi 1 2 11.86      mpi 2 2 12.90      mpi 4 2  7.00
  serial 1 3 11.29      mpi 1 3 11.17      mpi 2 3 11.98      mpi 4 3  6.32
  ```
  MPI with **2 workers was slower than with 1** (median 12.12 s vs 11.61 s, speedup 0.96×), but with 4 workers it was suddenly 1.7× faster. The counts were still correct (`ALL PASS`), so the bug was in performance, not in the result.

- **Hypotheses**:
  1. Sending the data costs more than the work saved (communication overhead of `comm.scatter` over the Docker network).
  2. Something else in the containers (Ray, Spark JVMs) uses the CPU while MPI runs.
  3. The two ranks are not really running in parallel: they are pinned to the same CPU core.

- **Tests**:
  1. Overhead would also hurt 4 workers, which sends *more* messages, but 4 workers was the fastest. Also, with 2 workers each rank scores only half of the reviews, which should save ~5 s, far more than sending 100,000 short texts over a local network. Hypothesis 1 does not explain it.
  2. `top` on the host during the run showed about 55% idle CPU and the Ray/Spark processes near 0%. Rejected.
  3. We asked OpenMPI where it puts the ranks:
     ```
     $ mpirun -n 2 --hostfile docker/hostfile --map-by node --report-bindings python -c "pass"
     [master:00639]  MCW rank 0 bound to socket 0[core 0[hwt 0]]: [B/.]
     [worker1:00420] MCW rank 1 bound to socket 0[core 0[hwt 0]]: [B/.]
     ```
     Both ranks are bound to **core 0**. Then we ran the same job with and without binding:
     ```
     mpirun -n 2 ...                 -> "seconds": 12.0573
     mpirun -n 2 ... --bind-to none  -> "seconds": 6.2069
     ```
     Confirmed.

- **Root cause**: OpenMPI binds each rank to a CPU core by default (to *core* when there are 2 or fewer ranks, to *socket* when there are more; that is why 4 workers looked fine). On real machines every node has its own core 0, but our 4 containers share the **same** host CPU, so "core 0 in master" and "core 0 in worker1" are the same physical core and the two ranks took turns on it.

- **Fix**: run `mpirun` with `--bind-to none` in cluster mode, so the operating system can place the ranks on any free core (`src/runner.py`, used by the test, the benchmark and the dashboard; also in the `Makefile` and the README commands).

- **Verification**: the single run above drops from 12.06 s to 6.21 s with the same counts (`pos=106867 neg=42895 neu=50238`), and the final benchmark on our laptop (`benchmarks/results.csv`, `docs/speedup.png`) shows MPI going from 19.23 s (1 worker) to 11.19 s (2) and 7.44 s (4). `python tests/test_correctness.py --workers 2` still prints `ALL PASS`.

- **AI use**: we built the 4-container version with an AI assistant (Claude). While running the benchmark it noticed the 2-worker MPI times, proposed the three hypotheses and the `--report-bindings` test, and proposed `--bind-to none`. We checked the evidence ourselves: we ran `--report-bindings` and the two timed runs (with and without binding) on our own cluster.

---

### Other bugs we hit (short)
- **The master container stopped right after `docker compose up` on our own laptop.** `docker compose ps` showed only worker1-3, and `docker compose logs master` said `PANIC ... Token authentication is enabled but no authentication token was found`. Our Ray version requires a shared secret token for a multi-node cluster; it had worked in the first test environment only because a token was already in `~/.ray/auth_token` there. Fix: on first start the master writes a random token (`secrets.token_hex(32)`) to `.ray_cluster/auth_token` in the shared project folder (ignored by git), and every container points `RAY_AUTH_TOKEN_PATH` at it (`docker/entrypoint.sh`, `docker-compose.yml`). Verified: after deleting the token and running `docker compose up`, all 4 containers stay up and the correctness test prints `ALL PASS` with Ray on all 4 containers.
- **The dashboard showed only `master` working during MPI runs.** The ranks on worker1-3 never sent their live events because `src/runner.py` added `mpirun -x EVENTS_URL -x RUN_ID` only if those variables were already in the web server's own environment, and the dashboard only set them for the subprocess. Fix: `command()` takes the run's environment (`env=`). Verified by printing the command before/after (the `-x` flags appear) and by watching a 4-worker MPI run on the dashboard.
- **Ray workers did not come back after the master restarted.** `docker restart master` starts a new Ray head, but worker1-3 stayed attached to the old one, so Ray runs waited forever. Fix: `docker/entrypoint.sh` checks every 10 s and re-joins the new head. Verified: all 4 Ray nodes back about 90 s after `docker restart master`.
- **The dashboard said the Spark workers were down although they worked.** The Spark master reports workers by IP, not by container name. Fix: also compare with `socket.gethostbyname(name)` (`web/app.py`).
