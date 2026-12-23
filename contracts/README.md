# Ortak Kafka Mesaj Sözleşmeleri (`contracts/`)

Bu dizin, **Üye 1 (Simülasyon ve Kontrol)** ile **Üye 2 (Veri Platformu)** arasındaki dört Kafka konusunun kesin JSON şemalarını ve birim kurallarını tanımlar.

## Kafka Konuları ve Sorumluluklar

| Konu (`.env` Değişkeni) | Gönderen → Alan | Örnek Şema | Temel İçerik |
| :--- | :--- | :--- | :--- |
| `traffic.raw` (`TOPIC_RAW`) | Üye 1 → Üye 2 | `traffic_raw.example.json` | Şerit/yön ölçümleri, araç sayısı, duran araç, toplam bekleme, hız, doluluk |
| `traffic.metrics` (`TOPIC_METRICS`) | Üye 2 → Üye 1 | `traffic_metrics.example.json` | Pencere sınırları ve hesaplanan trafik göstergeleri |
| `traffic.commands` (`TOPIC_COMMANDS`) | Üye 1 → Üye 1 *(Üye 2 kaydeder)* | `traffic_commands.example.json` | Karar kimliği, seçilen plan, gerekçe ve kaynak zamanı |
| `traffic.events` (`TOPIC_EVENTS`) | Üye 1 → Üye 2 | `traffic_events.example.json` | Gerçekleşen plan değişikliği, karar kimliği ve uygulanma zamanı |

## Ortak Alanlar ve Birimler

- **`run_id`** (`string`): Koşuyu tekil tanımlayan kimlik (ör. `S2_adaptive_seed11`).
- **`scenario`** (`string`): `S1` (Normal trafik), `S2` (Ani talep artışı), `S3` (Şerit kapasitesi azalması).
- **`mode`** (`string`): `fixed` (sabit zamanlı) veya `adaptive` (eşik tabanlı adaptif).
- **`seed`** (`int`): Rastgele tohum (ör. `11`, `22`, `33`).
- **`intersection_id`** (`string`): Bağlantılı kavşak kimliği (`K1`, `K2`, `K3`).
- **`direction`** (`string`): Yaklaşım yönü grubu (`main`, `side`).
- **Zaman birimleri:**
  - Simülasyon zamanı (`sim_time_sec`, `window_start_sec`, `window_end_sec`): **saniye (`float`)**.
  - Gerçek zaman (`source_ts_ms`, `spark_ts_ms`, `decided_ts_ms`, `applied_ts_ms`): **UTC milisaniye (`int64`)**.
- **Hız (`avg_speed_mps`):** **m/s**.
- **Doluluk (`occupancy_pct`):** **yüzde (`0.0 – 100.0`)**.

## Uçtan Uca Gecikme Eşleştirmesi

`clickhouse/writer.py`, `traffic.events` kaydını `decision_id` üzerinden `traffic.commands` kaydıyla eşleştirir. Olay mesajında `source_ts_ms` yer almasa dahi önbellekteki `traffic.commands.source_ts_ms` değeri kullanılarak gerçek uçtan uca gecikme hesaplanır:

```text
end_to_end_latency_ms = max(0, applied_ts_ms - source_ts_ms)
```

## Mevcut `simulation/trafik_verisi.py` Şemasıyla Uyumluluk

`spark/aggregations.py`, hem yukarıdaki kanonik İngilizce `traffic.raw` şemasını hem de `simulation/trafik_verisi.py` tarafından üretilen Türkçe alan adlarını (`deney_id`, `senaryo`, `algoritma`, `olcum_zamani`, `simulasyon_zamani`, `kavsak_id`, `serit_id`, `arac_sayisi`, `kuyruk_uzunlugu`, `ortalama_bekleme_sn`, `ortalama_hiz_m_s`, `doluluk_yuzde`, `faz`) otomatik olarak normalize ederek işler. `config/platform.yaml`, `simulation/kavsaklar.json` içindeki `K1–K5` kavşaklarını destekler.
