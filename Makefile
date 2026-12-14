# Usage: make up | run | test | bench | logs | down   (extra: make data-big)
# Dashboard: http://localhost:8000 after `make up`
EXEC = docker compose exec -T master

up:
	docker compose up -d --build

data-big:
	$(EXEC) python data/make_sample.py --n 200000 --out data/reviews_big.csv

run:
	$(EXEC) python src/serial/sentiment_serial.py
	$(EXEC) bash -c '$$MPIRUN -n 4 --hostfile $$MPI_HOSTFILE --bind-to none python src/distributed/mpi/sentiment_mpi.py'
	$(EXEC) python src/distributed/ray/sentiment_ray.py --workers 4
	$(EXEC) python src/distributed/spark/sentiment_spark.py --workers 4

test:
	$(EXEC) python tests/test_correctness.py --workers 4

bench:
	$(EXEC) bash benchmarks/run_benchmarks.sh

logs:
	docker compose logs --tail 30

down:
	docker compose down
