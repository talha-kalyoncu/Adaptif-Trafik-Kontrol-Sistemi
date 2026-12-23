# Kafka Bağlantı Kılavuzu (`kafka/`)

Docker Compose içindeki Kafka (KRaft, ZooKeeper'sız, `apache/kafka:3.8.1`) hem **host makineden** hem de **Docker konteynerlerinden** eşzamanlı erişim için çift dinleyiciyle (*dual listener*) yapılandırılmıştır.

## Bağlantı Adresleri

| Erişim Ortamı | Bootstrap Adresi | Kullanım |
| :--- | :--- | :--- |
| **Host makine** (yerel Python / SUMO) | `localhost:9092` | `simulation/trafik_verisi.py --kafka`, `kafka/test_connection.py` |
| **Docker ağı içi** (`traffic-net`) | `kafka:29092` | `spark`, `clickhouse-writer`, `sample-producer`, `simulation`, `controller` |

## Otomatik Oluşturulan Konular (`init_topics.sh`)

| Ortam Değişkeni | Konu Adı | Bölüm | Akış |
| :--- | :--- | :---: | :--- |
| `TOPIC_RAW` | `traffic.raw` | 3 | Üye 1 → Üye 2 (ham telemetri) |
| `TOPIC_METRICS` | `traffic.metrics` | 3 | Üye 2 → Üye 1 (10 sn pencere özetleri) |
| `TOPIC_COMMANDS` | `traffic.commands` | 1 | Üye 1 → Üye 1 *(Üye 2 kaydeder)* |
| `TOPIC_EVENTS` | `traffic.events` | 1 | Üye 1 → Üye 2 (uygulanan plan olayları) |

## Başlatma Komutları

### Yalnızca Kafka ve Konuları Ayağa Kaldırma
```bash
docker compose up -d kafka kafka-init
```

### Tüm Veri Platformunu Ayağa Kaldırma (Kafka + Spark + ClickHouse + Grafana)
```bash
cp .env.example .env
docker compose up -d kafka kafka-init clickhouse clickhouse-writer spark grafana
```

## Bağlantıyı Doğrulama

### Host Üzerinden Python Kontrolü
```bash
pip install kafka-python-ng pyyaml
python kafka/test_connection.py --bootstrap localhost:9092
```

### Üye 1 (`simulation/trafik_verisi.py`) ile Gönderim
`simulation/producer.py` varsayılan olarak `KAFKA_ADRESI=localhost:9092` ve `KAFKA_HAM_TOPIC=traffic.raw` kullandığından host makinede ek ayar gerekmeden bağlanır:
```bash
python simulation/trafik_verisi.py S1 60 sabit --kafka
```

### Konteyner İçinden Mesaj İzleme
```bash
docker exec -it g41-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 \
  --topic traffic.raw \
  --max-messages 5 \
  --from-beginning
```
