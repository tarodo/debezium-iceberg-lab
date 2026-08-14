# dlt runner: the whole transport is a Python process, not a service.
#
# git is not optional here — `dlt init` fetches verified sources from the
# dlt-hub repository through GitPython, and without it the scaffold comes out
# empty with a message about GIT_PYTHON_GIT_EXECUTABLE and nothing else.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# pyiceberg comes in via the extra; dlt pins it at >=0.9.1, which resolves to
# the same 0.11.1 lab 1 reads with — so measurement 4 compares like with like
# s3fs is not pulled in by the pyiceberg extra, and the filesystem destination
# needs it to reach MinIO: without it every load ends in
# `MissingDependencyException: Install s3fs to access S3`
RUN pip install --no-cache-dir "dlt[pyiceberg]" s3fs psycopg2-binary duckdb

ENV GIT_PYTHON_REFRESH=quiet
WORKDIR /app

# scaffolds the pg_replication verified source into /app. The destination
# argument only decides which example file is written; the pipelines below
# ignore it. Done at build time so a run never depends on github being up.
RUN dlt init pg_replication filesystem

# the pipeline scripts are mounted, not copied, so iterating on them costs a
# container restart instead of a rebuild
CMD ["/app/scripts/run-loop.sh"]
