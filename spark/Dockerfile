FROM apache/spark:3.5.3-python3

USER root
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Pre-cache Spark Kafka SQL connector jars during build for reliable startup
RUN echo "print('Kafka SQL connector jars cached')" > /tmp/prefetch.py && \
    /opt/spark/bin/spark-submit \
      --master local[1] \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      --conf spark.jars.ivy=/opt/spark/.ivy2 \
      /tmp/prefetch.py && \
    rm -f /tmp/prefetch.py

COPY config /app/config
COPY spark /app/spark

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--driver-memory", "512m", \
     "--conf", "spark.jars.ivy=/opt/spark/.ivy2", \
     "--conf", "spark.sql.shuffle.partitions=4", \
     "--conf", "spark.ui.enabled=false", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "/app/spark/streaming.py"]
