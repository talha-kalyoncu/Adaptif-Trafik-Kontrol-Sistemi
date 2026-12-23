FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY controller/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY simulation/adaptif_kontrol.py /app/simulation/adaptif_kontrol.py
COPY simulation/faz_bilgileri.json /app/simulation/faz_bilgileri.json
COPY controller /app/controller

CMD ["python", "/app/controller/decision_service.py", "--kafka"]
