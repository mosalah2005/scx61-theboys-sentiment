# Failure log

> DRAFT: this bug really happened while the starter code was being written (with AI help).
> Reproduce it yourselves (steps below), fill in YOUR own evidence, or replace it with a
> different real bug you hit. Do not submit it unverified.

## Failure: Spark workers crash with `ModuleNotFoundError: No module named 'sentiment_common'`
- **Symptom**: `python tests/test_correctness.py` printed MPI and Ray PASS, then the Spark run died with `PythonException: An exception was thrown from the Python worker ... ModuleNotFoundError: No module named 'sentiment_common'`.
- **Hypotheses**: (1) the package is not installed in the container; (2) the driver can import it but Spark's Python worker processes cannot; (3) the function is pickled by reference to a module that the workers do not have on their path.
- **Tests**: `python -c "import sys; sys.path.insert(0,'src'); import sentiment_common"` works on the driver (rules out 1); MPI and Ray workers worked because they inherit the path; the traceback comes from `pyspark/worker.py` (a separate process), pointing to 2 and 3.
- **Root cause**: `merge_counts` is sent to the workers by module reference; the worker processes did not have `src/` on `PYTHONPATH`.
- **Fix**: set `os.environ["PYTHONPATH"]` to the `src/` folder before creating the `SparkSession` (see `src/distributed/spark/sentiment_spark.py`). Link the commit here: TODO.
- **Verification**: `python tests/test_correctness.py` -> `spark : ... -> PASS` and `ALL PASS`.
- **AI use**: the starter code was generated with AI; the AI proposed the PYTHONPATH fix after reading the traceback; verify it yourselves by removing the line and re-running the test.
