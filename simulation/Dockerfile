FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/simulation
ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo
ENV PATH="${SUMO_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends \
      libatomic1 libx11-6 libxext6 libxrender1 libxi6 libxfixes3 libxft2 libxt6 \
      libxcb1 libfontconfig1 libfreetype6 libgl1 libglu1-mesa libgomp1 && \
    rm -rf /var/lib/apt/lists/*

COPY simulation/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY simulation /app/simulation

CMD ["sh", "-c", "sleep 12 && exec python /app/simulation/trafik_verisi.py \"${SCENARIO:-S2}\" \"${SIM_DURATION_SEC:-240}\" \"${MODE:-adaptif_koordineli}\" --kafka --seed \"${SEED:-42}\" --step-delay \"${STEP_DELAY_SEC:-0.25}\""]
