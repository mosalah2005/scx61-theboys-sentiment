# Usage: make up | run | test | bench | down   (extra: make data-big)
EXEC = docker compose exec -T cluster

up:
	docker compose up -d --build

data-big:
	$(EXEC) python data/make_sample.py --n 200000 --out data/reviews_big.csv

run:
	$(EXEC) python src/serial/sentiment_serial.py
	$(EXEC) bash -c '$$MPIRUN -n 2 python src/distributed/mpi/sentiment_mpi.py'
	$(EXEC) python src/distributed/ray/sentiment_ray.py --workers 2
	$(EXEC) python src/distributed/spark/sentiment_spark.py --workers 2

test:
	$(EXEC) python tests/test_correctness.py

bench:
	$(EXEC) bash benchmarks/run_benchmarks.sh

down:
	docker compose down
