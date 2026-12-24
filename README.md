# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu projede Üsküdar Nuhkuyusu Caddesi üzerinde birbirine bağlı 5 kavşak modellendi. Amacımız trafik yoğunluğuna göre yeşil ışık sürelerini ayarlamak ve sabit zamanlı kontrol ile adaptif kontrolün sonuçlarını karşılaştırmaktır. Simülasyon SUMO ile çalışır; veriler Kafka üzerinden Spark’a, kararlar ise ayrı bir kontrol servisi üzerinden yeniden SUMO’ya gönderilir. Veriler ClickHouse’a kaydedilir ve Grafana üzerinden görüntülenir. Makine öğrenmesi kullanılmamıştır.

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

### Sistem nasıl çalışıyor?
- **Karar algoritması:** Kuyruk uzunluğu ve diğer trafik göstergeleri 10 saniyelik pencerelerde değerlendirilir. Eşikler, ardışık pencere onayı, histerezis ve 20 saniyelik minimum değişiklik aralığı kullanılır. K3 ve K4 ortak döngü ile yönetilir.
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

### 1. Ortam dosyası
Windows PowerShell:
```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```
Linux/macOS:
```bash
cp -n .env.example .env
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
`.env` içindeki `SCENARIO` (`S1`, `S2`, `S3`), `MODE` (`sabit_koordineli`, `adaptif_koordineli`), `SEED` (`42`, `43`, `44`), `SIM_DURATION_SEC` ve `STEP_DELAY_SEC` ayarları ile senaryo seçilebilir. Tekrarlı deneylerde eski pencere durumunun yeni koşuya karışmaması için aşağıdaki deney otomasyonu kullanılır.

## Deneyler ve sonuçlar

- **S1:** Normal trafik.
- **S2:** 600–1200. saniyeler arasında trafik talebi artar.
- **S3:** 600–1200. saniyeler arasında bir şerit kapatılır.

Nihai değerlendirme, Docker üzerinde S1/S2/S3 × sabit/adaptif × 42/43/44 tohumları ile yapılır. Her koşu 2400 simülasyon saniyesidir; `STEP_DELAY_SEC=0.25` ile yaklaşık 3–4 saat sürer. Her koşudan önce Spark ve karar servisi yeniden oluşturulur; eski ClickHouse verileri korunur. Windows uyku modu deney boyunca devre dışı olmalıdır.

```bash
# Kısa Docker ön testi
python experiments/docker_deneyleri.py --hizli

# Tam Docker deney grubu; yarıda kesilirse aynı batch adıyla devam edilebilir
python experiments/docker_deneyleri.py --batch final-20261224
```

Sonuçlar `results/tmp/docker_deneyleri/final-20261224/` altında her koşu için ayrı XML, JSONL ve iki CSV dosyası olarak saklanır. Nihai CSV'lerin depoya alınmış kopyaları:

- `results/summary_18_runs_docker.csv`: trafik performansı (CO₂ dahil)
- `results/system_metrics_18_runs_docker.csv`: uçtan uca gecikme, işlem hızı, ham kayıt kapsaması ve pencere sürekliliği

Yerel deney sonuçlarını da `results/summary_18_runs.csv` dosyasında sakladık. İlk aşamada algoritmayı yerel olarak test ettik. Daha sonra Kafka ve Spark dahil bütün sistemi Docker üzerinde aynı 18 deneyle çalıştırdık. Nihai değerlendirmede Docker sonuçları kullanılmıştır. 18 koşunun her birinde 69.600 ham kayıt üretilmiş ve işlenmiştir; toplam 1.252.800 kayıt, hatalı kayıt 0. Pencere sürekliliği %99,58'dir (son pencere watermark nedeniyle kapanmaz). Sabit yöntemde adaptif komut uygulanmadığı için uçtan uca kontrol gecikmesi uygulanabilir değildir.

```bash
# Grafana deney panelini nihai CSV dosyalarından yeniden üretme
python monitoring/make_experiment_dashboard.py
docker compose restart grafana
```

Grafana'da **Traffic Platform** klasöründe canlı trafik paneli ve **Grup 41 - Deneysel Performans Karşılaştırması** paneli bulunur. İkincisi tamamlanmış 18 Docker deneyini senaryo ve tohum filtreleriyle gösterir.


### Yerel ve Docker sonuçlarının karşılaştırılması

Ortalama bekleme süresine göre sonuçlar (saniye):

| Senaryo | Sabit kontrol | Yerel adaptif | Docker adaptif | Yerel iyileşme | Docker iyileşme |
|---|---:|---:|---:|---:|---:|
| S1 | 44.62 | 33.55 | 33.51 | %24.82 | %24.91 |
| S2 | 62.57 | 41.68 | 51.86 | %33.39 | %17.12 |
| S3 | 45.26 | 33.03 | 34.67 | %27.01 | %23.39 |

Docker testlerinde adaptif kontrol üç senaryoda da sabit kontrolden daha iyi sonuç verdi. S2'de yerel test kadar büyük bir iyileşme elde edemedik. Yerel testte karar doğrudan uygulanırken Docker sisteminde verinin Kafka ve Spark üzerinden geçmesi, güvenli faz geçişi ve cooldown gibi etkenler vardır. Bu farkın tek bir nedeni olduğunu söyleyemeyiz; nedenleri ayrı ayrı deneylerle ölçmedik. Docker deneyleri gerçek dağıtık bir sistemin gecikmelerini içerir ama gerçek bir şehirde yapılmış saha deneyi değildir.

Diğer trafik metrikleri için [Docker karşılaştırma tablosu](results/comparison_table_docker.md) ve [yerel/Docker karşılaştırması](results/local_docker_comparison.md) incelenebilir.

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
