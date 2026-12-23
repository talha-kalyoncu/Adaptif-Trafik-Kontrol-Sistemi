FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY clickhouse/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY config /app/config
COPY clickhouse /app/clickhouse

CMD ["python", "/app/clickhouse/writer.py"]
