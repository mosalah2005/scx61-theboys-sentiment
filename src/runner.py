"""One place that builds the command line for every implementation.

Used by tests/test_correctness.py, benchmarks/bench.py and the web dashboard,
so all three run the code in exactly the same way.

Cluster mode is switched on by environment variables that docker-compose sets
on every container:
  MPI_HOSTFILE      -> mpirun starts one rank per container (over SSH)
  RAY_ADDRESS       -> Ray connects to the Ray cluster (head = master)
  SPARK_MASTER_URL  -> Spark uses the standalone cluster (master + 4 workers)
Without them (e.g. on your laptop without Docker) everything runs locally.
"""
import os
import shlex
import sys

PY = sys.executable
MPIRUN = os.environ.get("MPIRUN", "mpirun --allow-run-as-root --oversubscribe")
IMPLS = ("serial", "mpi", "ray", "spark")
SCRIPTS = {
    "serial": "src/serial/sentiment_serial.py",
    "mpi": "src/distributed/mpi/sentiment_mpi.py",
    "ray": "src/distributed/ray/sentiment_ray.py",
    "spark": "src/distributed/spark/sentiment_spark.py",
}


def command(impl, workers, data, limit=None, env=None):
    """env = the environment the command will run with (default: this process)."""
    env = os.environ if env is None else env
    script = SCRIPTS[impl]
    args = f"--data {shlex.quote(data)}" + (f" --limit {int(limit)}" if limit else "")
    if impl == "serial":
        return f"{PY} {script} {args}"
    if impl == "mpi":
        mpi = f"{MPIRUN} -n {workers}"
        hostfile = env.get("MPI_HOSTFILE")
        if hostfile:
            # --bind-to none: every container sees the SAME host cores, and OpenMPI's
            # default (bind each rank to core 0 when n <= 2) put all ranks on one core.
            # See docs/FAILURE_LOG.md.
            mpi += f" --hostfile {hostfile} --map-by node --bind-to none"
        # pass the dashboard settings to the ranks in the other containers
        for var in ("EVENTS_URL", "RUN_ID", "PYTHONPATH"):
            if env.get(var):
                mpi += f" -x {var}"
        return f"{mpi} {PY} {script} {args}"
    return f"{PY} {script} {args} --workers {workers}"
