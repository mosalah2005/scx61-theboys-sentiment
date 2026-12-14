#!/usr/bin/env bash
# Starts the services of ONE container. The role comes from docker-compose:
#   ROLE=master  -> SSH + Ray head + Spark master + Spark worker + web dashboard (port 8000)
#   ROLE=worker  -> SSH + Ray worker node + Spark worker
# Every container is also a compute node (1 CPU each = 4 workers in total).
set -e

# --- SSH (mpirun starts the MPI ranks in the other containers over SSH) ---
# SSH sessions do not see Docker's ENV, so we copy the variables MPI/Python need.
env | grep -E '^(PATH|OMPI_|PYTHONPATH|JAVA_HOME|SPARK_|PYSPARK_|RAY_|LANG)=' > /root/.ssh/environment
mkdir -p /run/sshd
/usr/sbin/sshd

CPUS="${NODE_CPUS:-1}"
SPARK_CLASS="$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')/bin/spark-class"

wait_for() {  # wait_for host port
  for _ in $(seq 1 120); do
    (echo > "/dev/tcp/$1/$2") >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "timeout waiting for $1:$2" >&2
}

# Ray clusters need a shared secret token (Ray >= 2.5x). The master creates it once in
# the shared project folder; every container reads it via RAY_AUTH_TOKEN_PATH.
TOKEN_FILE="${RAY_AUTH_TOKEN_PATH:-/app/.ray_cluster/auth_token}"
export RAY_AUTH_TOKEN_PATH="$TOKEN_FILE"

if [ "$ROLE" = "master" ]; then
  if [ ! -s "$TOKEN_FILE" ]; then
    mkdir -p "$(dirname "$TOKEN_FILE")"
    python -c 'import secrets; print(secrets.token_hex(32), end="")' > "$TOKEN_FILE"
    echo "[master] created Ray cluster token"
  fi
  echo "[master] starting Ray head"
  ray start --head --port=6379 --num-cpus="$CPUS" --include-dashboard=false \
      --object-store-memory=200000000 --disable-usage-stats
  echo "[master] starting Spark master + Spark worker"
  "$SPARK_CLASS" org.apache.spark.deploy.master.Master --host master --port 7077 --webui-port 8080 \
      > /tmp/spark-master.log 2>&1 &
  wait_for master 7077
  "$SPARK_CLASS" org.apache.spark.deploy.worker.Worker spark://master:7077 \
      --cores "$CPUS" --memory 1g --webui-port 8081 > /tmp/spark-worker.log 2>&1 &
  echo "[master] dashboard on http://localhost:8000"
  exec python -m uvicorn web.app:app --host 0.0.0.0 --port 8000 --app-dir /app
else
  wait_for master 6379
  echo "[$(hostname)] joining Ray cluster"
  ray start --address=master:6379 --num-cpus="$CPUS" --object-store-memory=200000000 \
      --disable-usage-stats
  wait_for master 7077
  echo "[$(hostname)] starting Spark worker"
  "$SPARK_CLASS" org.apache.spark.deploy.worker.Worker spark://master:7077 \
      --cores "$CPUS" --memory 1g --webui-port 8081 > /tmp/spark-worker.log 2>&1 &
  # If the master container restarts, the Ray head is new: re-join it automatically.
  # (Spark workers re-register with the Spark master by themselves.)
  while true; do
    sleep 10
    if ! pgrep -f raylet > /dev/null; then
      echo "[$(hostname)] Ray node stopped, re-joining master"
      ray stop --force > /dev/null 2>&1 || true
      wait_for master 6379
      ray start --address=master:6379 --num-cpus="$CPUS" --object-store-memory=200000000 \
          --disable-usage-stats > /dev/null 2>&1 || true
    fi
  done
fi
