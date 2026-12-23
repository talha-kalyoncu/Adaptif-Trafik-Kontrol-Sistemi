# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje; **OpenStreetMap**, **Eclipse SUMO**, **Python (TraCI)**, **Apache Kafka (KRaft)**, **Apache Spark Structured Streaming**, **ClickHouse**, **Grafana** ve **Docker Compose** teknolojilerini tek bir modüler mimaride birleştirerek, makine öğrenmesi veya pekiştirmeli öğrenme kullanmadan eşik tabanlı ve koordineli adaptif trafik sinyal kontrolünü gerçekleştiren uçtan uca bir sistemdir.

## Mimari ve Veri Akışı

```text
OpenStreetMap (Üsküdar Nuhkuyusu, K1–K5 / 29 şerit)
   -> simulation/trafik_verisi.py --kafka (SUMO + TraCI)
       -> Kafka: traffic.raw
           -> spark/streaming.py (10 sn pencere, append modu, dual şema)
               -> Kafka: traffic.metrics
                   -> controller/decision_service.py --kafka (Eşik + Hysteresis + K3-K4 Koordinasyonu)
                       -> Kafka: traffic.commands
                           -> simulation/komut_kontrol.py (Güvenli faz geçişi)
                               -> Kafka: traffic.events
                                   -> clickhouse/writer.py (decision_id E2E gecikme)
                                       -> ClickHouse -> Grafana (Canlı Panel)
```

### Temel Tasarım İlkeleri
- **ML / RL Kullanılmaz:** Tüm kontrol kararları ölçülebilir trafik göstergelerine, ardışık pencere onayına ve *hysteresis* eşiklerine dayanır.
- **Katman Ayrımı:** Analiz (`spark/`) yalnızca pencere metriklerini üretir; hiçbir TraCI veya sinyal değiştirme mantığı içermez. Karar (`controller/`) ve uygulama (`simulation/`) Kafka üzerinden ayrıştırılmıştır.
- **Modüler Yapılandırma:** Kafka konu adları, pencere süresi, kavşak kimlikleri (`K1–K5`) ve veritabanı ayarları `.env` ve `config/platform.yaml` dosyalarından okunur.
- **Düşük Bellek Profili (8–12 GB RAM Uyumlu):** KRaft Kafka (`512m`), Alpine ClickHouse (`768m` limit / `640 MiB` tavan), `clickhouse-writer` (`128m`), Spark `local[2]` (`960m`), Alpine Grafana (`200m`), `controller` (`128m`), `simulation` (`384m`).

### Kafka Bağlantı Bilgileri (Host vs. Docker)
| Ortam | Bootstrap Adresi | Açıklama |
| :--- | :--- | :--- |
| Host makine (yerel Python / SUMO) | `localhost:9092` | `simulation/trafik_verisi.py --kafka` ve `kafka/test_connection.py` |
| Docker ağı içi (`traffic-net`) | `kafka:29092` | Tüm konteyner içi servisler |

Ayrıntılı Kafka kılavuzu: [kafka/README.md](kafka/README.md).

## Kurulum ve Tek Komutla Çalıştırma

### Ön Koşullar
- Docker Desktop (veya Docker Engine + Docker Compose v2)
- En az 8 GB sistem RAM'i

### 1. Ortam Dosyası
```bash
cp .env.example .env
```

### 2. Tüm Kapalı Çevrim Sistemi Başlatma (Tek Komut)
```bash
docker compose up -d --build
```
- **Grafana Canlı Panel:** `http://localhost:3000` (varsayılan giriş `.env` içindedir: `admin` / `admin`)
- **ClickHouse HTTP:** `http://localhost:8123`

### 3. Opsiyonel Örnek Veri Üretici Modu (SUMO Olmadan)
```bash
docker compose --profile mock up -d --build kafka kafka-init clickhouse clickhouse-writer spark grafana sample-producer
```

### 4. Senaryo ve Kontrol Modu Değiştirme
`.env` içindeki `SCENARIO` (`S1`, `S2`, `S3`), `MODE` (`sabit_koordineli`, `adaptif_koordineli`), `SEED` (`42`, `43`, `44`), `SIM_DURATION_SEC` ve `STEP_DELAY_SEC` değerlerini değiştirip simülasyonu tekrar başlatın:
```bash
docker compose up -d --force-recreate simulation
```

## Deneyler (18 Koşum), Sistem Metrikleri ve Karşılaştırma Grafikleri

```bash
# 18 koşum (S1/S2/S3 x sabit_koordineli/adaptif_koordineli x 3 tohum)
python experiments/deneyleri_calistir.py

# ClickHouse üzerinden sistem performans metrikleri (E2E gecikme, kayıt/sn, süreklilik)
python monitoring/system_metrics.py --out-dir results

# Karşılaştırma tabloları (CSV/MD/LaTeX) ve yüksek çözünürlüklü PNG grafikler
python monitoring/comparison.py --input-csv results/summary_18_runs.csv --out-dir results
```

## Doğrulama ve Testler

```bash
pytest tests/test_spark_aggregations.py tests/test_clickhouse_writer.py tests/test_monitoring.py -v
python tests/check_submission_compliance.py
# Docker yığını çalışırken:
python kafka/test_connection.py --bootstrap localhost:9092
python tests/verify_e2e_pipeline.py
```

## Veri Kaynağı ve Üçüncü Taraf Kütüphaneler
- **Yol Ağı:** OpenStreetMap contributors (ODbL 1.0), Üsküdar / İstanbul — Nuhkuyusu Caddesi (`K1–K5`).
- **Trafik Simülasyonu:** Eclipse SUMO, TraCI, sumolib.
- **Veri Platformu:** Apache Kafka (`3.8.1`), Apache Spark (`3.5.3`, `spark-sql-kafka-0-10_2.12:3.5.3`), ClickHouse (`24.8-alpine`), Grafana OSS (`11.2.2`, `grafana-clickhouse-datasource`).
- **Python Kütüphaneleri:** `kafka-python-ng`, `PyYAML`, `requests`, `pandas`, `numpy`, `matplotlib`, `pytest`.
