# Üye 2 Rapor Bölümü — Veri Platformu, Akış Analizi, Depolama ve Görselleştirme

## 1. Yazılım Mimarisi ve Veri Akışı

Sistem, analiz ve kontrol katmanlarının birbirinden tamamen ayrıldığı servis tabanlı bir mimari olarak tasarlanmıştır. Tüm servisler `docker-compose.yml` içinde ortak `traffic-net` köprü ağında çalışır; konu adları, pencere süresi, kavşak kimlikleri ve veritabanı ayarları kod içine gömülmeyip `.env` ve `config/platform.yaml` dosyalarından okunur.

```mermaid
flowchart LR
    Sim["Üye 1: SUMO + TraCI (K1, K2, K3)"] -->|"traffic.raw"| Kafka["Apache Kafka (KRaft)"]
    Kafka --> Spark["Spark Structured Streaming (10 sn Pencere)"]
    Spark -->|"traffic.metrics"| Kafka
    Kafka -->|"traffic.metrics"| Dec["Üye 1: Karar Servisi"]
    Dec -->|"traffic.commands"| Kafka
    Kafka -->|"traffic.commands"| Sim
    Sim -->|"traffic.events"| Kafka
    Kafka -->|"metrics / commands / events"| Writer["ClickHouse Writer (decision_id Eşleştirme)"]
    Spark -->|"stream_health"| CH["ClickHouse (Zaman Serisi Depo)"]
    Writer --> CH
    CH --> Grafana["Grafana (Canlı İzleme Paneli)"]
    CH --> Mon["monitoring/ (Sistem KPI ve 18 Koşum Analizi)"]
```

## 2. Apache Kafka Altyapısı ve Konu Tasarımı

8–12 GB bellekli makinelerde kararlı çalışabilmesi için Kafka, ZooKeeper bağımlılığı olmadan **KRaft** modunda (`-Xms256m -Xmx384m`, `mem_limit: 512m`) yapılandırılmıştır. `kafka/init_topics.sh` betiği dört konuyu otomatik oluşturur:

- `traffic.raw`: Ham şerit/yön telemetrisi (Üye 1 → Üye 2, 3 bölüm)
- `traffic.metrics`: Spark 10 sn pencere özetleri (Üye 2 → Üye 1, 3 bölüm)
- `traffic.commands`: Eşik tabanlı karar komutları (Üye 1 → Üye 1, Üye 2 kayıt altına alır, 1 bölüm)
- `traffic.events`: TraCI üzerinden güvenli fazda uygulanan sinyal değişimleri (Üye 1 → Üye 2, 1 bölüm)

SUMO entegrasyonu öncesinde platformu bağımsız doğrulayabilmek için `kafka/sample_producer.py` örnek üreticisi hazırlanmıştır.

## 3. Spark Structured Streaming Pencere Analizi

`spark/streaming.py` ve `spark/aggregations.py`, tek konteynerde `local[2]` ve `512m` sürücü belleği ile (`mem_limit: 960m`) çalışır. Hiçbir eşik kararı veya TraCI kontrol çağrısı içermez.

- **Şema ve Hatalı Kayıt Yönetimi:** `parse_and_tag_raw_df`, bozuk JSON, eksik zorunlu alan veya aralık dışı (`occupancy_pct` ∉ `[0, 100]`, negatif sayım) kayıtları akışı çökertmeden ayırıp `malformed_records` sayacıyla `stream_health` tablosuna işler.
- **Zaman Pencereleri:** `sim_time_sec` üzerinden `10` saniyelik *tumbling* pencerelerde (`2 sn` watermark) her `(run_id, scenario, mode, seed, intersection_id, direction)` için kuyruk uzunluğu, ortalama bekleme süresi, ortalama hız (`m/s`), doluluk (`%`), araç sayısı ortalaması ve throughput hesaplanır.

## 4. ClickHouse Analitik Depolama ve Uçtan Uca Gecikme Ölçümü

`clickhouse/low_memory.xml` ile ağır sistem izleme tabloları devre dışı bırakılarak `512 MB` sunucu bellek tavanı uygulanmıştır. `clickhouse/init.sql` beş `MergeTree` tablosu tanımlar:

1. `windowed_metrics`: Spark pencere metrikleri
2. `control_commands`: Karar komutları
3. `applied_events`: Uygulanan sinyal değişimleri ve `end_to_end_latency_ms`
4. `stream_health`: Mikro-batch işleme hızı (`records_per_sec`), süre ve hatalı kayıt sayıları
5. `experiment_summary`: 18 deney koşusunun birleşik trafik ve sistem özetleri

`clickhouse/writer.py`, `decision_id` değerini sınırlı LRU önbellekte tutarak `traffic.events` ile `traffic.commands` kayıtlarını eşleştirir ve gerçek uçtan uca gecikmeyi hesaplar:

`end_to_end_latency_ms = max(0, applied_ts_ms - source_ts_ms)`

## 5. Grafana Canlı Gösterge Paneli

`grafana/Dockerfile` imajı `grafana-clickhouse-datasource` eklentisini derleme sırasında kurar; `grafana/provisioning/` ve `grafana/dashboards/adaptive_traffic_overview.json` ile panel sıfır tıklamayla hazır açılır:

- `K1`, `K2`, `K3` güncel yoğunluk durumu ve etkin sinyal planı tablosu
- Kuyruk uzunluğu ve ortalama bekleme süresi zaman serileri
- Gerçekleşen kontrol değişiklikleri zaman çizelgesi (*State Timeline*)
- Ortalama/P95 uçtan uca gecikme (`ms`), işlenen kayıt/saniye, hatalı kayıt sayısı ve veri akış sürekliliği
- Ortalama hız (`m/s`) ve doluluk (`%`) trendleri

## 6. Sistem Metrikleri ve 18 Koşum Karşılaştırma Yöntemi

- `monitoring/system_metrics.py`: Her koşu için ortalama, medyan, P95 ve maksimum uçtan uca gecikme, ortalama kayıt/saniye, hatalı kayıt yüzdesi ve pencere sürekliliği oranını hesaplar (`results/system_metrics_summary.csv` ve `.md`).
- `monitoring/comparison.py`: 18 koşuluk (`S1`, `S2`, `S3` × `fixed`, `adaptive` × 3 tohum) veri setinde 3 tohum ortalaması ± standart sapma ve sabit zamanlıya göre yüzde değişim/iyileşme tablolarını (`CSV`, `Markdown`, `LaTeX`) ve 7 adet yüksek çözünürlüklü PNG grafiğini (`results/figures/`) üretir.

## 7. Kullanılan Veri Platformu Kütüphaneleri

- Apache Kafka (`apache/kafka:3.8.1`), Apache Spark Structured Streaming (`apache/spark:3.5.3-python3`, `spark-sql-kafka-0-10_2.12:3.5.3`)
- ClickHouse (`clickhouse/clickhouse-server:24.8-alpine`), Grafana OSS (`grafana/grafana-oss:11.2.2-alpine`, `grafana-clickhouse-datasource`)
- Python paketleri: `kafka-python-ng`, `PyYAML`, `requests`, `pandas`, `numpy`, `matplotlib`, `pytest`
