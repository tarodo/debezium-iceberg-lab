FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# bake the DuckDB extensions into the image: installing them at runtime needs
# the internet on every container start, which breaks offline and recreated runs
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL iceberg; INSTALL httpfs;')"
COPY *.py ./
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python", "runner.py"]
