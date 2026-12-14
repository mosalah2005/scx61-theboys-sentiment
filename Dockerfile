FROM python:3.12-slim

# OpenMPI (mpi4py) + SSH (mpirun reaches the other containers) + Java (Spark) + compiler (mpi4py)
RUN apt-get update && apt-get install -y --no-install-recommends \
        openmpi-bin libopenmpi-dev openssh-server openssh-client \
        default-jre-headless build-essential procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=1000 --retries=10 -r requirements.txt

# Password-less SSH between the containers (all built from this image, so they
# share one key). Fine for a lab cluster on a private Docker network only.
RUN mkdir -p /root/.ssh && ssh-keygen -q -t ed25519 -N "" -f /root/.ssh/id_ed25519 \
    && cp /root/.ssh/id_ed25519.pub /root/.ssh/authorized_keys \
    && printf "Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n  LogLevel ERROR\n" > /root/.ssh/config \
    && chmod 700 /root/.ssh && chmod 600 /root/.ssh/* \
    && echo "PermitUserEnvironment yes" >> /etc/ssh/sshd_config \
    && echo "PermitRootLogin prohibit-password" >> /etc/ssh/sshd_config

# We run as root inside the containers, so OpenMPI needs these flags.
# btl/oob = use TCP over the Docker network (eth0) between containers.
ENV OMPI_ALLOW_RUN_AS_ROOT=1 OMPI_ALLOW_RUN_AS_ROOT_CONFIRM=1 \
    OMPI_MCA_btl=tcp,self OMPI_MCA_btl_tcp_if_include=eth0 OMPI_MCA_oob_tcp_if_include=eth0 \
    MPIRUN="mpirun --allow-run-as-root --oversubscribe" \
    PYSPARK_PYTHON=python PYSPARK_DRIVER_PYTHON=python \
    PYTHONUNBUFFERED=1

COPY . .
# started with bash, so it works even if Windows removed the exec bit
ENTRYPOINT ["bash", "/app/docker/entrypoint.sh"]
