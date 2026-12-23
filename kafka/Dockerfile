FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY kafka/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY config /app/config
COPY kafka /app/kafka

CMD ["python", "/app/kafka/sample_producer.py", "--include-control-sim", "--inject-malformed"]
