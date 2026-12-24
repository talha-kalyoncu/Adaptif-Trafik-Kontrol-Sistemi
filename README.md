# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Yazılım Geliştirme I · Proje II · Grup 41**

## Özet

Bu çalışmada Üsküdar Nuhkuyusu Caddesi üzerinde birbirine bağlı beş sinyalize kavşak SUMO ortamında modellenmiştir. Trafik verileri Kafka ve Spark ile işlenmiş, ayrı bir eşik tabanlı karar servisi üzerinden sinyal süreleri güncellenmiştir. ClickHouse ve Grafana ile veri akışı, kavşak göstergeleri ve kontrol değişiklikleri izlenmiştir. Üç trafik senaryosu, iki kontrol yöntemi ve üç rastgele tohumla önce 18 yerel, ardından 18 bütünleşik Docker deneyi gerçekleştirilmiştir. Docker sonuçlarında ortalama bekleme süresi senaryoya göre %17,12–%24,91 azalmıştır. Sistem gerçek bir şehirde değil, gerçek yol geometrisi ve sentetik trafik talebi kullanılarak simülasyon ortamında değerlendirilmiştir.

## 1. Problem tanımı ve amaç

Sabit zamanlı sinyal planları trafik talebi değiştiğinde yeşil sürelerini doğrudan uyarlayamaz. Özellikle ana yönde talep arttığında veya şerit kapasitesi düştüğünde kuyruk ve bekleme süresi artabilir. Bu projede amaç, trafik verisinden hesaplanan göstergeleri kullanarak sinyal sürelerini uyarlamak ve sabit zamanlı yöntemle karşılaştırmaktır. İkinci amaç, gerçek zamanlı veri işleme ve kapalı çevrim kontrol altyapısını tek bir bütünleşik sistemde göstermektir. Proje dokümanının kapsamına uygun olarak makine öğrenmesi veya pekiştirmeli öğrenme kullanılmamıştır.

## 2. Gerçek yol ağı ve veri hazırlama

Çalışma alanı İstanbul, Üsküdar ilçesindeki Nuhkuyusu Caddesi koridorudur. OpenStreetMap yol geometrisi SUMO ağına dönüştürülmüş; kavşak bağlantıları, şeritler, dönüşler ve sinyal fazları Netedit ile düzenlenmiştir. K1–K5 olmak üzere beş kavşak ve toplam 29 izlenen giriş şeridi bulunmaktadır. K3 ile K4 bağlantılı olarak koordine edilir. Yol ağı `simulation/network/nuhkuyusu.net.xml`, kavşak kimlikleri `simulation/kavsaklar.json`, faz bilgileri `simulation/faz_bilgileri.json` dosyalarında saklanmaktadır.

![SUMO simülasyonu ve beş kavşak](docs/figures/sumo_simulasyon.png)

*Şekil 1. SUMO'da modellenen Nuhkuyusu Caddesi. Yeşil dairelerle izlenen beş kavşak işaretlenmiştir. Yol geometrisi kaynağı: OpenStreetMap katkıcıları (ODbL).*

![Yakın kavşaklar arasındaki trafik kuyruğu](docs/figures/sorunluyer.png)

*Şekil 2. Birbirine yakın kavşaklar arasındaki araç birikmesine örnek. Bu tür bağlantılarda bir kavşağın sinyal süresi diğer kavşaktaki trafik akışını da etkileyebilir.*

**K3 ve K4 koordinasyonu:** Harita ve simülasyon testlerinde, birbirine yakın olan bu iki kavşak arasındaki kısa bağlantıda araçların birikmesi önemli bir sorun olarak ele alındı. Kavşaklar bağımsız çalıştığında bir kavşaktan yeşil ışıkla çıkan araçlar diğerinde kırmızıya yakalanabilir; kuyruk büyürse önceki kavşağın çıkışını da etkileyebilir. Bu nedenle K3 ve K4 için ortak bir sinyal döngüsü tasarlandı. Amaç, ana koridor üzerindeki geçişleri daha uyumlu hâle getirmek ve iki kavşağın birbirini olumsuz etkilemesini azaltmaktır.

Gerçek trafik sayım verisi kullanılmamıştır. İki yönlü ana koridor akışı ve `randomTrips.py` ile önceden oluşturulan ortak arka plan trafiği kullanılmıştır. Ana rota ve arka plan talebi her kontrol yöntemi için aynıdır. Ana trafik 0–1800. saniye aralığında üretilir; simülasyon 2400. saniyeye kadar çalışır.

| Senaryo | Trafik koşulu | Ana koridor talebi (A→B / B→A, araç/saat) |
|---|---|---|
| S1 | Normal trafik | 0–1800 sn: 600 / 600 |
| S2 | Ani talep artışı | 0–600 sn: 600 / 600; 600–1200 sn: 1600 / 900; 1200–1800 sn: 600 / 600 |
| S3 | Kapasite azalması | 0–1800 sn: 600 / 600; 600–1200 sn arasında bir şerit kapalı |

Senaryolar `simulation/senaryo_uret.py` ile hazırlanmıştır. S3 için `simulation/s3_yol_calismasi.add.xml` dosyasında `1560971679#0_0` şeridi kapatılır. Trafik simülasyonunun rotaları ve yapılandırmaları depoda tutulmaktadır.

## 3. Yazılım mimarisi ve veri akışı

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

*Şekil 3. Kapalı çevrim veri akışı ve servisler arasındaki bağlantılar.*

| Bileşen | Görev |
|---|---|
| SUMO / Python / TraCI | Araç ve şerit ölçümlerini üretir; sinyal sürelerini uygular. |
| Apache Kafka | Ham veri, analiz, karar ve uygulama olaylarını ayrı topic'lerde taşır. |
| Spark Structured Streaming | Verileri 10 saniyelik pencerelerde işler, kuyruk, bekleme, hız ve doluluk göstergelerini hesaplar. |
| Karar servisi | Analiz sonuçlarından eşik tabanlı süre planı oluşturur. |
| ClickHouse writer | Metrikleri, komutları ve olayları kaydeder; karar kimliğiyle gecikme eşleştirir. |
| ClickHouse | Zaman serisi ve deney izleme verilerini saklar. |
| Grafana | Canlı kavşak durumu, sinyal planı, kontrol değişiklikleri, trafik ve sistem performansı. |
| Docker Compose | Servislerin ortak ağda başlatılmasını sağlar. |

Kafka topic'leri `traffic.raw`, `traffic.metrics`, `traffic.commands`, `traffic.events` olarak tanımlıdır. Analiz katmanı SUMO'ya doğrudan müdahale etmez; kontrol kararı Kafka üzerinden geri gönderilir. Spark 10 saniyelik pencere, 2 saniye watermark ve 2 saniye tetikleme aralığıyla yapılandırılmıştır. .env ve `config/platform.yaml` platform ayarlarını içerir; kavşak/faz eşlemeleri ayrı JSON dosyalarındadır. Farklı bir yol ağına uyarlama için kavşak, faz ve koordinasyon kurallarının yeniden düzenlenmesi gerekir. Kafka'ya host bilgisayardan `localhost:9092`, Docker ağı içinden `kafka:29092` ile erişilir. Servisler düşük bellek profiliyle yapılandırılmıştır. Ayrıntılı bağlantı ayarları [Kafka kılavuzunda](kafka/README.md) yer alır.

## 4. Kontrol yöntemleri ve eşik mantığı

**Sabit zamanlı (baseline):** Aynı yol ağında önceden tanımlanmış, koordineli faz süreleri değiştirilmeden uygulanır. Adaptif yönteme referans oluşturur.

**Eşik tabanlı adaptif:** Her yeşil faz için hizmet verdiği şeritlerin pencere ortalama kuyruklarının maksimumu alınır. Düşük yoğunluk (≤1 araç), yüksek yoğunluk (≥4 araç), diğer durumlarda orta yoğunluk seçilir. Histerezis ile yüksek seviye kuyruk 3'ün üzerinde kaldığı sürece; düşük seviye ise 2'nin altında kaldığı sürece korunabilir. Yeni durum iki ardışık değerlendirmede onaylanır. Yeşil süreleri aşağıdaki şekilde belirlenir:

| Yoğunluk | Süre değişikliği |
|---|---|
| Düşük | Normal yeşil süresi − 10 sn |
| Orta | Normal yeşil süresi |
| Yüksek | Normal yeşil süresi + 15 sn |

Hesaplanan bağımsız yeşil süreleri 10–55 saniye aralığına sınırlandırılır; K3–K4 koordinasyonunda K4 ana yol yeşili 60 saniyeye kadar çıkabilir. Sarı fazlar korunur. Kararlar güvenli faz geçişlerinde uygulanır ve minimum 20 simülasyon saniyesi değişiklik aralığı kullanılır. Bu yapı sık plan değişikliklerini azaltmayı amaçlar.

K3 ve K4 ortak döngünün başında birlikte güncellenir. K3 ana yol yeşili iki kavşağın ihtiyaçları dikkate alınarak seçilir; K4 ana yoluna 5 saniye eklenir. K3'ün yan yol ve dönüş yeşillerinin toplamı 35 saniye ile sınırlandırılır. K4'ün yan yol yeşili bu iki sürenin toplamına eşitlenir. Örneğin başlangıç adaptif planı K3 için `[40, 5, 20, 5, 15, 5]`, K4 için `[45, 5, 35, 5]` şeklindedir; her ikisinin toplam döngüsü 90 saniyedir. Karar uygulamasında döngü sürelerinin eşitliği ve ortak faz başlangıcı kontrol edilir. K1, K2 ve K5 ise kendi trafik göstergelerine göre değerlendirilir. Koordinasyonun tek başına katkısını ayrı bir deneyle ölçmedik.

```text
Her tamamlanan analiz penceresi için:
    Her kavşak ve yeşil faz için ilgili şeritlerin kuyruklarını oku
    En yüksek şerit kuyruğuna göre aday yoğunluğu belirle
    Histerezis ve iki ardışık değerlendirme koşulunu kontrol et
    Normal yeşil süreyi yoğunluğa göre güncelle
    K3–K4 koordinasyonunu uygula
    Sinyal planını Kafka üzerinden SUMO'ya gönder
    Güvenli geçişte ve minimum kontrol aralığı dolduğunda uygula
```

İlgili dosyalar: `simulation/adaptif_kontrol.py`, `controller/decision_service.py`, `simulation/komut_kontrol.py`.

## 5. Deneysel tasarım

Her deney grubu 3 senaryo × 2 yöntem × 3 tohum (42, 43, 44) = 18 koşudan oluşmaktadır. Yerel deneyler ilk algoritma değerlendirmesi, Docker deneyleri nihai bütünleşik sistem değerlendirmesidir. Her koşuda aynı yol ağı, karşılıklı aynı senaryo ve tohum, 2400 saniye simülasyon süresi ve bir saniyelik simülasyon adımı kullanılmıştır. Docker deneyleri `STEP_DELAY_SEC=0.25` ile yaklaşık 3–4 saatte tamamlanmıştır. Deneylerde araç bekleme süresi, ortalama/maksimum kuyruk, seyahat süresi, geçiş kapasitesi (throughput), ortalama hız, araç başına duruş, zaman kaybı ve toplam CO₂ ölçülmüştür. Sistem tarafında ham kayıt kapsaması, pencere sürekliliği, işlenen kayıt/saniye ve uçtan uca kontrol gecikmesi hesaplanmıştır.

Trafik karşılaştırmalarında üç koşunun ortalaması ve standart sapması kullanılmıştır. Daha düşük olması istenen metriklerde iyileşme `(sabit − adaptif) / sabit × 100`, hız ve throughput için `(adaptif − sabit) / sabit × 100` olarak hesaplanmıştır. Pozitif değer iyileşmeyi, negatif değer kötüleşmeyi gösterir.

## 6. Deney sonuçları

### 6.1. Docker trafik performansı

Tablo 1. Üç farklı tohumun ortalaması ± standart sapma; yüzde değerler CSV karşılaştırma çıktısından alınmıştır.

| Senaryo | Metrik | Sabit (ort. ± SS) | Adaptif (ort. ± SS) | İyileşme (%) |
|---|---|---:|---:|---:|
| S1 | Ortalama bekleme (sn) | 44,62 ± 0,54 | 33,51 ± 1,21 | 24,91 |
| S1 | Ortalama kuyruk (araç) | 10,66 ± 0,17 | 8,41 ± 0,27 | 21,08 |
| S1 | Ortalama seyahat (sn) | 144,58 ± 0,82 | 133,46 ± 1,55 | 7,69 |
| S1 | Geçiş kapasitesi (araç/saat) | 1350,00 ± 0,00 | 1350,00 ± 0,00 | 0,00 |
| S1 | Ortalama hız (m/s) | 9,72 ± 0,06 | 10,46 ± 0,09 | 7,61 |
| S1 | Araç başına duruş | 1,84 ± 0,03 | 1,88 ± 0,04 | -2,21 |
| S1 | Toplam CO₂ (kg) | 370,57 ± 1,41 | 357,48 ± 2,31 | 3,53 |
| S1 | Zaman kaybı (sn) | 72,50 ± 0,70 | 61,37 ± 1,49 | 15,34 |
| S1 | Maksimum kuyruk (araç) | 38,33 ± 0,94 | 33,33 ± 0,47 | 13,04 |
| S2 | Ortalama bekleme (sn) | 62,57 ± 0,73 | 51,86 ± 4,39 | 17,12 |
| S2 | Ortalama kuyruk (araç) | 15,61 ± 0,12 | 13,61 ± 0,73 | 12,77 |
| S2 | Ortalama seyahat (sn) | 171,85 ± 1,06 | 161,29 ± 6,14 | 6,15 |
| S2 | Geçiş kapasitesi (araç/saat) | 1675,50 ± 0,00 | 1675,50 ± 0,00 | 0,00 |
| S2 | Ortalama hız (m/s) | 8,72 ± 0,05 | 9,16 ± 0,22 | 5,08 |
| S2 | Araç başına duruş | 2,40 ± 0,04 | 2,44 ± 0,18 | -1,61 |
| S2 | Toplam CO₂ (kg) | 516,37 ± 2,58 | 500,34 ± 12,01 | 3,10 |
| S2 | Zaman kaybı (sn) | 98,87 ± 0,95 | 88,30 ± 6,16 | 10,69 |
| S2 | Maksimum kuyruk (araç) | 82,33 ± 0,47 | 83,33 ± 10,62 | -1,21 |
| S3 | Ortalama bekleme (sn) | 45,26 ± 0,77 | 34,67 ± 2,77 | 23,39 |
| S3 | Ortalama kuyruk (araç) | 10,86 ± 0,06 | 8,69 ± 0,61 | 20,01 |
| S3 | Ortalama seyahat (sn) | 146,57 ± 0,96 | 136,12 ± 3,74 | 7,13 |
| S3 | Geçiş kapasitesi (araç/saat) | 1350,00 ± 0,00 | 1350,00 ± 0,00 | 0,00 |
| S3 | Ortalama hız (m/s) | 9,59 ± 0,05 | 10,28 ± 0,26 | 7,19 |
| S3 | Araç başına duruş | 1,91 ± 0,02 | 1,93 ± 0,10 | -1,07 |
| S3 | Toplam CO₂ (kg) | 374,46 ± 1,21 | 364,24 ± 6,77 | 2,73 |
| S3 | Zaman kaybı (sn) | 74,48 ± 0,85 | 64,04 ± 3,71 | 14,02 |
| S3 | Maksimum kuyruk (araç) | 40,33 ± 0,47 | 35,00 ± 1,41 | 13,22 |

![Grafana senaryo bazlı deney grafikleri](docs/figures/grafana_deneyler.png)

*Şekil 4. Grafana'da 18 Docker deneyinin senaryo bazlı sabit ve adaptif kontrol karşılaştırması. Grafikler üç tohumun ortalama değerlerinden oluşturulmuştur.*

### 6.2. Sistem performansı

18 Docker koşusunda toplam 1.252.800 ham kayıt (koşu başına 69.600) üretilip işlenmiştir. Hatalı kayıt sayısı sıfırdır. Her koşuda ham kayıt kapsaması %100, pencere sürekliliği %99,58'dir. Beklenen 6960 şerit-pencere kaydından 6931'i oluşmuş; son 10 saniyelik pencere watermark nedeniyle kapanmamıştır. Bu fark ham kayıt kaybı olarak yorumlanmamalıdır.

| Senaryo | Yöntem | Ort. işlenen kayıt/sn | Ort. E2E (sn) | Koşu P95 ort. (sn) | Eşleşen kontrol olayları |
|---|---|---:|---:|---:|---:|
| S1 | Sabit | 337,05 | — | — | 0 |
| S1 | Adaptif | 334,24 | 5,77 | 7,61 | 108 |
| S2 | Sabit | 340,44 | — | — | 0 |
| S2 | Adaptif | 340,45 | 5,60 | 7,20 | 152 |
| S3 | Sabit | 339,09 | — | — | 0 |
| S3 | Adaptif | 337,19 | 5,68 | 7,20 | 117 |

Tablodaki E2E değerleri üç koşunun ortalamalarıdır; koşu P95 değerlerinin ortalaması tüm olayların ortak P95 değeri değildir. Gecikme, kaynağın üretim zamanından eşleştirilmiş adaptif kontrol olayının uygulama zamanına kadar geçen gerçek süreyi ölçer. Veri işleme ve güvenli faza geçiş beklemesini birlikte içerir. Sabit yöntemde adaptif komut olmadığından kontrol gecikmesi hesaplanamaz. Tam ölçümler `results/system_metrics_18_runs_docker.csv` içindedir.

![18 koşunun sistem ölçümleri](docs/figures/grafana_sistem.png)

*Şekil 5. Her senaryo, yöntem ve tohum için sistem ölçümlerinin Grafana tablosu.*

![Grafana canlı trafik izleme paneli](docs/figures/grafana_canli.png)

*Şekil 6. S1 adaptif kısa doğrulama koşusunun canlı izleme panelinde kaydedilen görünümü (son pencere: 230 simülasyon saniyesi). Bu kısa koşu, nihai 18 deneyin sonuçlarına dahil değildir.*

### 6.3. Yerel ve Docker karşılaştırması

| Senaryo | Sabit bekleme (sn) | Yerel adaptif (sn) | Docker adaptif (sn) | Yerel iyileşme | Docker iyileşme |
|---|---:|---:|---:|---:|---:|
| S1 | 44,62 | 33,55 | 33,51 | %24,82 | %24,91 |
| S2 | 62,57 | 41,68 | 51,86 | %33,39 | %17,12 |
| S3 | 45,26 | 33,03 | 34,67 | %27,01 | %23,39 |

Yerel deneyler algoritmanın doğrudan SUMO'ya uygulanmasını, Docker deneyleri Kafka–Spark–SUMO bütünleşik sistemini değerlendirmiştir. Docker koşullarında S1, S2 ve S3 bekleme süreleri sırasıyla %24,91, %17,12 ve %23,39 azalmıştır. Yerel ve Docker uygulama koşulları farklıdır; sistem iletişim gecikmesinin, güvenli faz geçişinin ve kontrol aralığının ayrı etkileri ölçülmediğinden iki sonuç grubu arasındaki fark tek bir nedene bağlanamaz.

## 7. Tartışma ve sonuç

Eşik tabanlı adaptif yöntem, üç senaryoda da ortalama bekleme, kuyruk, seyahat süresi ve CO₂ emisyonunda iyileşme sağlamıştır. Ortalama hız artmış, geçiş kapasitesi değişmemiştir. Bununla birlikte araç başına duruş sayısı Docker ortamında üç senaryoda da bir miktar artmış; S2'de maksimum kuyruk %1,21 artmıştır. Yüksek talep koşullarında iyileşmenin daha sınırlı olması, bütünleşik sistemde optimizasyon alanı bulunduğunu göstermektedir. Adaptif yöntemin bütün metriklerde daha iyi olduğu söylenemez.

Deneyler gerçek yol geometrisi üzerinde sentetik trafikle yürütülmüştür; gerçek şehir trafiğine doğrudan genellenemez. Üç tohum özet istatistikler sağlar fakat istatistiksel anlamlılık testi yapılmamıştır. Docker servisleri tek bilgisayarda çalıştırıldığından dağıtık ağ ve donanım koşullarındaki saha performansı ayrıca araştırılmalıdır. Gelecek çalışmalarda eşikler ve koordinasyon parametreleri farklı talep seviyelerinde denenebilir. Mevcut çalışma, ölçülebilir trafik göstergeleriyle kapalı çevrim kontrolün ve veri platformunun birlikte çalıştırılabildiğini göstermiştir.

## 8. Yeniden üretilebilirlik ve deney dosyaları

### Kurulum ve tek komutla çalıştırma

#### Ön koşullar
- Docker Desktop (veya Docker Engine + Docker Compose v2)
- En az 8 GB sistem RAM'i

#### 1. Ortam dosyası
Windows PowerShell:
```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```
Linux/macOS:
```bash
cp -n .env.example .env
```

#### 2. Tüm Kapalı Çevrim Sistemi Başlatma (Tek Komut)
```bash
docker compose up -d --build
```
- **Grafana Canlı Panel:** `http://localhost:3000` (varsayılan giriş `.env` içindedir: `admin` / `admin`)
- **ClickHouse HTTP:** `http://localhost:8123`

![Docker servisleri](docs/figures/docker_servisler.png)

*Şekil 7. Docker Desktop'taki servisler. Görüntü deneyler sonrasında alınmıştır; simülasyon tamamlanmış, veri platformu servisleri çalışmaya devam etmektedir. `kafka-init` tek seferlik başlangıç servisidir.*

#### 3. Opsiyonel Örnek Veri Üretici Modu (SUMO Olmadan)
```bash
docker compose --profile mock up -d --build kafka kafka-init clickhouse clickhouse-writer spark grafana sample-producer
```

#### 4. Senaryo ve Kontrol Modu Değiştirme
`.env` içindeki `SCENARIO` (`S1`, `S2`, `S3`), `MODE` (`sabit_koordineli`, `adaptif_koordineli`), `SEED` (`42`, `43`, `44`), `SIM_DURATION_SEC` ve `STEP_DELAY_SEC` ayarları ile senaryo seçilebilir. Tekrarlı deneylerde eski pencere durumunun yeni koşuya karışmaması için aşağıdaki deney otomasyonu kullanılır.

### Deneyleri yeniden çalıştırma

```bash
python experiments/docker_deneyleri.py --hizli
python experiments/docker_deneyleri.py --batch final-20261224
```

İkinci komut 18 koşuyu başlatır; uzun deney sırasında Windows uyku modu kapalı olmalıdır. Aynı batch adıyla kesilmiş koşu grubu sürdürülebilir. Docker, temel sistem için yeterlidir; deney otomasyonu ve testleri için ayrıca host bilgisayarda Python gerekir. Deney çıktıları `results/tmp/docker_deneyleri/` altında oluşur. Nihai özetler depodadır:

- [Docker trafik sonuçları](results/summary_18_runs_docker.csv)
- [Docker sistem sonuçları](results/system_metrics_18_runs_docker.csv)
- [Docker karşılaştırma tablosu](results/comparison_table_docker.md)
- [Yerel trafik sonuçları](results/summary_18_runs.csv)
- [Yerel/Docker karşılaştırması](results/local_docker_comparison.md)

Grafana'da **Traffic Platform** klasöründen canlı panel ve deney karşılaştırma paneli açılabilir. Canlı panelde güncel koşuyu seçip uygun zaman aralığını ayarlamak gerekir; bitmiş koşular yeni veri üretmez. Deney paneli CSV özetlerinden yeniden üretilebilir:

```bash
python monitoring/make_experiment_dashboard.py
docker compose restart grafana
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
