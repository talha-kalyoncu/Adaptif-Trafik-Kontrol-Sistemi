# Üye 2 Rapor Bölümü — Veri Platformu, Akış Analizi, Depolama ve Canlı Sonuçlar

## 1. Yazılım Mimarisi ve Kapalı Çevrim Veri Akışı

Sistem, analiz ve kontrol katmanlarının birbirinden tamamen ayrıldığı servis tabanlı bir mimari olarak tasarlanmıştır. Tüm servisler `docker-compose.yml` içinde ortak `traffic-net` köprü ağında tek bir `docker compose up -d --build` komutuyla ayağa kalkar; konu adları, pencere süresi, kavşak kimlikleri (`K1–K5`) ve veritabanı ayarları kod içine gömülmeyip `.env` ve `config/platform.yaml` dosyalarından okunur.

```mermaid
flowchart LR
    Sim["SUMO + TraCI (K1–K5, 29 şerit)"] -->|"traffic.raw"| Kafka["Apache Kafka (KRaft)"]
    Kafka --> Spark["Spark Structured Streaming (10 sn Pencere, Append)"]
    Spark -->|"traffic.metrics"| Kafka
    Kafka -->|"traffic.metrics"| Dec["Karar Servisi (Eşik + Hysteresis + K3-K4 Koordinasyon)"]
    Dec -->|"traffic.commands"| Kafka
    Kafka -->|"traffic.commands"| Sim
    Sim -->|"traffic.events"| Kafka
    Kafka -->|"metrics / commands / events"| Writer["ClickHouse Writer (decision_id Eşleştirme)"]
    Spark -->|"stream_health"| CH["ClickHouse (Zaman Serisi Depo)"]
    Writer --> CH
    CH --> Grafana["Grafana (Canlı İzleme Paneli)"]
    CH --> Mon["monitoring/ (Sistem KPI ve 18 Koşum Analizi)"]
```

## 2. Apache Kafka ve Spark Structured Streaming

- **Kafka (KRaft):** ZooKeeper olmadan `-Xms256m -Xmx384m` (`mem_limit: 512m`) ile çift dinleyicili yapılandırılmıştır: host makine `localhost:9092`, Docker ağı içi `kafka:29092`. `kafka/init_topics.sh` dört konuyu otomatik oluşturur (`traffic.raw`, `traffic.metrics`, `traffic.commands`, `traffic.events`).
- **Spark (`spark/streaming.py`, `spark/aggregations.py`):** `local[2]`, `driver-memory 512m`, `mem_limit: 960m`, sıfır kontrol/TraCI kodu.
  - Bozuk JSON ve aralık dışı kayıtları akışı durdurmadan ayırır.
  - `outputMode("append")` ile her 10 saniyelik pencere watermark sonrası yalnızca bir kez yayınlanır (tekrarlı karar tetiklemesi engellenir).
  - Hem kanonik İngilizce `contracts/` şemasını hem Türkçe `simulation/trafik_verisi.py` alan adlarını otomatik normalize edip `traffic.metrics` üzerine çift şema yayınlar (`doluluk_yuzde 0–1 → 0–100` normalizasyonu dahil).

## 3. ClickHouse Depolama, Grafana ve Canlı Sistem Doğrulaması

`clickhouse/low_memory.xml` ile ağır sistem izleme tabloları devre dışı bırakılarak `640 MiB` bellek tavanı (`mem_limit: 768m`) uygulanmıştır. `clickhouse/writer.py`, `decision_id` ve `(run_id, pencere_bitis)` üzerinden `traffic.commands` ve `traffic.events` kayıtlarını eşleştirerek gerçek uçtan uca gecikmeyi hesaplar.

**Canlı Kapalı Çevrim Docker Doğrulaması (`S2`, `adaptif_koordineli`, `240 sn`):**
- **Toplam canlı konteyner bellek kullanımı:** **`~1.52 GiB`** (7 aktif konteyner: `spark 848 MiB`, `kafka 387 MiB`, `clickhouse 166 MiB`, `grafana 68 MiB`, `simulation 44 MiB`, `clickhouse-writer 25 MiB`, `controller 19 MiB`).
- **ClickHouse kayıtları:** `windowed_metrics: 522`, `control_commands: 18`, `applied_events: 42`, `stream_health: 26`.
- **İşlenen kayıt/saniye:** **`287.14 kayıt/sn`** (**`%0.00` hatalı kayıt**).
- **Uçtan uca gecikme (güvenli faz geçişi beklemesi dahil):** ortalama `10.78 sn` (medyan `6.80 sn`).

Grafana paneli (`grafana/dashboards/adaptive_traffic_overview.json`, `http://localhost:3000`): `K1–K5` güncel durum/etkin plan, kuyruk ve bekleme zaman serileri, uygulanan faz değişikliklerinin zaman çizelgesi, uçtan uca gecikme, kayıt/sn ve hız/doluluk trendlerini canlı gösterir.

## 4. Gerçek 18 Koşum Deney Sonuçları (`S1`, `S2`, `S3` × 2 Yöntem × 3 Tohum = 18 × 2400 sn)

Aynı rota dosyaları, `2400 sn` süre ve `seed = 42, 43, 44` tohumlarıyla yürütülen karşılaştırma (`results/summary_18_runs.csv`, `results/comparison_table.md`, `results/figures/*.png`):

| Senaryo | Metrik | Sabit Zamanlı (Ort ± SS) | Adaptif Eşik Tabanlı (Ort ± SS) | İyileşme (%) |
| :--- | :--- | :---: | :---: | :---: |
| S1 Normal Trafik | Ort. Bekleme Süresi (sn) | 44.62 ± 0.54 | 33.55 ± 2.30 | **+24.82%** |
| S1 Normal Trafik | Ort. Kuyruk Uzunluğu (araç) | 10.66 ± 0.17 | 7.92 ± 0.31 | **+25.71%** |
| S1 Normal Trafik | Ort. Seyahat Süresi (sn) | 144.58 ± 0.82 | 133.23 ± 3.36 | **+7.85%** |
| S1 Normal Trafik | Throughput (araç/saat) | 1350.00 ± 0.00 | 1350.00 ± 0.00 | 0.00% |
| S1 Normal Trafik | Ortalama Hız (m/s) | 9.72 ± 0.06 | 10.56 ± 0.22 | **+8.64%** |
| S1 Normal Trafik | Araç Başına Duruş Sayısı | 1.84 ± 0.03 | 1.83 ± 0.11 | **+0.64%** |
| S2 Ani Talep Artışı | Ort. Bekleme Süresi (sn) | 62.57 ± 0.73 | 41.68 ± 1.63 | **+33.39%** |
| S2 Ani Talep Artışı | Ort. Kuyruk Uzunluğu (araç) | 15.61 ± 0.12 | 11.14 ± 0.54 | **+28.64%** |
| S2 Ani Talep Artışı | Ort. Seyahat Süresi (sn) | 171.85 ± 1.06 | 145.48 ± 1.42 | **+15.35%** |
| S2 Ani Talep Artışı | Throughput (araç/saat) | 1675.50 ± 0.00 | 1675.50 ± 0.00 | 0.00% |
| S2 Ani Talep Artışı | Ortalama Hız (m/s) | 8.72 ± 0.05 | 9.89 ± 0.05 | **+13.46%** |
| S2 Ani Talep Artışı | Araç Başına Duruş Sayısı | 2.40 ± 0.04 | 2.02 ± 0.05 | **+15.61%** |
| S3 Şerit Kapasitesi Azalması | Ort. Bekleme Süresi (sn) | 45.26 ± 0.77 | 33.03 ± 1.29 | **+27.01%** |
| S3 Şerit Kapasitesi Azalması | Ort. Kuyruk Uzunluğu (araç) | 10.86 ± 0.06 | 7.68 ± 0.54 | **+29.27%** |
| S3 Şerit Kapasitesi Azalması | Ort. Seyahat Süresi (sn) | 146.57 ± 0.96 | 133.40 ± 1.65 | **+8.99%** |
| S3 Şerit Kapasitesi Azalması | Throughput (araç/saat) | 1350.00 ± 0.00 | 1350.00 ± 0.00 | 0.00% |
| S3 Şerit Kapasitesi Azalması | Ortalama Hız (m/s) | 9.59 ± 0.05 | 10.51 ± 0.09 | **+9.52%** |
| S3 Şerit Kapasitesi Azalması | Araç Başına Duruş Sayısı | 1.91 ± 0.02 | 1.84 ± 0.07 | **+3.43%** |

Tüm senaryolarda özellikle yoğun talep (`S2`) ve kapasite düşüşü (`S3`) koşullarında ortalama bekleme süresi `%27–33`, kuyruk uzunluğu `%29` ve seyahat süresi `%9–15` oranında iyileşmiştir.

## 5. Kullanılan Kütüphaneler ve Kaynaklar
- OpenStreetMap contributors (ODbL 1.0), Eclipse SUMO, TraCI, sumolib
- Apache Kafka (`3.8.1`), Apache Spark (`3.5.3`, `spark-sql-kafka-0-10_2.12:3.5.3`), ClickHouse (`24.8-alpine`), Grafana OSS (`11.2.2`, `grafana-clickhouse-datasource`)
- Python paketleri: `kafka-python-ng`, `PyYAML`, `requests`, `pandas`, `numpy`, `matplotlib`, `pytest`
