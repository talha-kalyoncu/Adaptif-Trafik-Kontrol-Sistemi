# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi — Grup 41 (Veri Platformu)

Bu depo, **Docker Compose**, **Apache Kafka (KRaft)**, **Apache Spark Structured Streaming**, **ClickHouse**, **Grafana** ve sistem/karşılaştırma modüllerini içeren bütünleşik veri platformunu ve Üye 1 / Üye 2 ortak mesaj sözleşmelerini barındırır.

## Mimari ve Sorumluluk Sınırı

- **Üye 1 (Simülasyon ve Kontrol):** `simulation/`, `controller/`, `experiments/` klasörlerini geliştirir ve yalnızca Kafka konuları üzerinden veri alışverişi yapar.
- **Üye 2 (Veri Platformu — bu depo kapsamı):** `kafka/`, `spark/`, `clickhouse/`, `grafana/`, `monitoring/` ve `docker-compose.yml` bileşenlerini sağlar.
- **Ortak:** `contracts/`, `config/`, `docs/`, `results/`, `.env.example`, `.gitignore`, `README.md`.

### Kafka Konuları (`contracts/`)
| Konu | Akış Yönü | İçerik |
| :--- | :--- | :--- |
| `traffic.raw` | Üye 1 → Üye 2 | Ham kavşak/yön telemetrisi (`K1`, `K2`, `K3`) |
| `traffic.metrics` | Üye 2 → Üye 1 | Spark 10 sn pencere özetleri |
| `traffic.commands` | Üye 1 → Üye 1 *(Üye 2 kaydeder)* | Eşik tabanlı karar komutları |
| `traffic.events` | Üye 1 → Üye 2 | Gerçekleşen plan değişiklikleri ve uygulanma zamanı |

### Kafka Bağlantı Bilgileri (Host vs. Docker)
| Ortam | Bootstrap Adresi | Açıklama |
| :--- | :--- | :--- |
| Host makine (yerel Python / SUMO) | `localhost:9092` | `simulation/trafik_verisi.py --kafka` ve `kafka/test_connection.py` |
| Docker ağı içi (`traffic-net`) | `kafka:29092` | Konteyner içi servisler (`spark`, `clickhouse-writer`, `simulation`, `controller`) |

Yalnızca Kafka'yı başlatmak için: `docker compose up -d kafka kafka-init` (ayrıntılar: [kafka/README.md](kafka/README.md)).

### Düşük Bellek Profili (8–12 GB RAM Uyumlu)
- KRaft Kafka (`512m`), Alpine ClickHouse (`640m`, 512 MB sunucu tavanı), `clickhouse-writer` (`128m`), Spark `local[2]` (`960m`, `driver-memory 512m`), Alpine Grafana (`200m`).

### Tasarım İlkeleri
- **ML / RL kullanılmaz.**
- **Analiz ve kontrol ayrımı:** `spark/` yalnızca pencere analizi yapar; sinyal değiştirme veya TraCI kodu içermez.
- **Modüler yapılandırma:** Konu adları, pencere süresi, kavşak kimlikleri ve tablo adları `.env` ve `config/platform.yaml` dosyalarından okunur.

## Kurulum ve Çalıştırma

### Ön Koşullar
- Docker Desktop (veya Docker Engine + Docker Compose v2)
- En az 8 GB RAM

### 1. Ortam Dosyası
```bash
cp .env.example .env
```

### 2. Veri Platformunu Tek Komutla Başlatma (SUMO Olmadan Test)
```bash
docker compose --profile mock up --build
```
- **Grafana:** `http://localhost:3000` (`.env` içindeki varsayılan kullanıcı/parola: `admin` / `admin`)
- **ClickHouse HTTP:** `http://localhost:8123`

### 3. Üye 1 Entegrasyonu Sonrası Bütünleşik Çalıştırma
Üye 1 `simulation/` ve `controller/` klasörlerini eklediğinde tek komut yeterlidir:
```bash
docker compose --profile full up --build
```

## Sistem Metrikleri ve 18 Koşum Karşılaştırma Grafikleri

```bash
# ClickHouse üzerinden sistem performans özetini (gecikme, kayıt/sn, süreklilik) üretme
python monitoring/system_metrics.py

# 18 koşum (S1/S2/S3 x fixed/adaptive x 3 tohum) ortalama tabloları ve grafikleri
python monitoring/comparison.py --from-clickhouse
# veya Üye 1'in CSV çıktısından:
python monitoring/comparison.py --input-csv results/summary_18_runs.csv
```

Çıktılar `results/` ve `results/figures/` klasörlerine kaydedilir (`CSV`, `Markdown`, `LaTeX`, `PNG`).

## Doğrulama ve Testler

```bash
pytest tests/test_spark_aggregations.py tests/test_clickhouse_writer.py tests/test_monitoring.py -v
python tests/check_submission_compliance.py
# Docker yığını çalışırken:
python tests/verify_e2e_pipeline.py
```

## Üçüncü Taraf Kütüphaneler
Apache Kafka (`3.8.1`), Apache Spark (`3.5.3`), ClickHouse (`24.8-alpine`), Grafana OSS (`11.2.2-alpine`), `grafana-clickhouse-datasource`, `kafka-python-ng`, `PyYAML`, `requests`, `pandas`, `numpy`, `matplotlib`, `pytest`.
