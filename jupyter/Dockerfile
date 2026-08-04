FROM quay.io/jupyter/minimal-notebook:latest
RUN pip install --no-cache-dir \
    "pyiceberg[pyarrow,s3fs]==0.11.*" \
    "duckdb==1.5.*" \
    "psycopg[binary]==3.2.*" \
    pandas fastavro jupytext
# bake the DuckDB extensions in: the notebooks call INSTALL, which would
# otherwise hit the internet on every fresh container
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL iceberg; INSTALL httpfs;')"
