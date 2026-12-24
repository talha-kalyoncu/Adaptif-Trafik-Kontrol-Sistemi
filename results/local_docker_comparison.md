# Yerel ve Docker deneylerinin karşılaştırılması

Her ortamda 3 senaryo, 2 yöntem ve 3 tohum kullanıldı. Yüzdeler her ortamın kendi sabit kontrolüne göre hesaplandı. Sabit kontrol ölçümleri iki ortamda da aynı; adaptif uygulama koşulları farklı.

| Senaryo | Metrik | Yerel sabit | Yerel adaptif | Docker sabit | Docker adaptif | Yerel iyileşme | Docker iyileşme |
|---|---|---:|---:|---:|---:|---:|---:|
| S1 | Bekleme (sn) | 44.62 | 33.55 | 44.62 | 33.51 | 24.82% | 24.91% |
| S1 | Kuyruk (araç) | 10.66 | 7.92 | 10.66 | 8.41 | 25.71% | 21.08% |
| S1 | CO₂ (kg) | 370.57 | 356.44 | 370.57 | 357.48 | 3.81% | 3.53% |
| S1 | Seyahat (sn) | 144.58 | 133.23 | 144.58 | 133.46 | 7.85% | 7.69% |
| S1 | Hız (m/s) | 9.72 | 10.56 | 9.72 | 10.46 | 8.64% | 7.61% |
| S2 | Bekleme (sn) | 62.57 | 41.68 | 62.57 | 51.86 | 33.39% | 17.12% |
| S2 | Kuyruk (araç) | 15.61 | 11.14 | 15.61 | 13.61 | 28.64% | 12.77% |
| S2 | CO₂ (kg) | 516.37 | 464.20 | 516.37 | 500.34 | 10.10% | 3.10% |
| S2 | Seyahat (sn) | 171.85 | 145.48 | 171.85 | 161.29 | 15.35% | 6.15% |
| S2 | Hız (m/s) | 8.72 | 9.89 | 8.72 | 9.16 | 13.46% | 5.08% |
| S3 | Bekleme (sn) | 45.26 | 33.03 | 45.26 | 34.67 | 27.01% | 23.39% |
| S3 | Kuyruk (araç) | 10.86 | 7.68 | 10.86 | 8.69 | 29.27% | 20.01% |
| S3 | CO₂ (kg) | 374.46 | 357.71 | 374.46 | 364.24 | 4.47% | 2.73% |
| S3 | Seyahat (sn) | 146.57 | 133.40 | 146.57 | 136.12 | 8.99% | 7.13% |
| S3 | Hız (m/s) | 9.59 | 10.51 | 9.59 | 10.28 | 9.52% | 7.19% |

Yerel testler geliştirme sırasında yapıldı. Docker testleri, gerçek mesajlaşma ve veri işleme zincirini kapsadığı için nihai değerlendirmede esas alındı. Her iki grupta adaptif yöntemin davranışı aynı olmayabilir: minimum değişiklik aralığı, güvenli faz geçişi ve eşzamanlı olmayan karar uygulaması farklılığa katkıda bulunabilir. Ayrı bir etki analizi yapılmadığından nedenlerin katkısı ölçülmüş değildir. Bu sonuçlar gerçek sahada ölçülmüş trafik verileri değildir.
