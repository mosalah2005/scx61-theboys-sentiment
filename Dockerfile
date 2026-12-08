FROM python:3.12-slim

# OpenMPI (for mpi4py) + Java (for PySpark) + compiler (to build mpi4py)
RUN apt-get update && apt-get install -y --no-install-recommends \
        openmpi-bin libopenmpi-dev default-jre-headless build-essential \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=1000 --retries=10 -r requirements.txt

# We run as root inside the container, so OpenMPI needs these flags
ENV OMPI_ALLOW_RUN_AS_ROOT=1 OMPI_ALLOW_RUN_AS_ROOT_CONFIRM=1 \
    MPIRUN="mpirun --allow-run-as-root --oversubscribe"

COPY . .
CMD ["sleep", "infinity"]
