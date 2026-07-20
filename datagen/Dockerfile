FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.2.*"
COPY gen.py .
ENV PYTHONUNBUFFERED=1
CMD ["python", "gen.py"]
