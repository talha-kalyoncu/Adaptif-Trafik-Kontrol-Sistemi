import sys
import csv
import json
import subprocess
import xml.etree.ElementTree as ET

from pathlib import Path
from datetime import datetime
from collections import defaultdict

proje = Path(__file__).resolve().parent.parent
simulation = proje / "simulation"
sonuclar = simulation / "sonuclar" / "denemeler"

senaryolar = ["S1", "S2", "S3"]
algoritmalar = ["sabit_koordineli", "adaptif_koordineli"]
seedler = [42, 43, 44]
sure = 2400

# kısa test seçeneği
if "--hizli" in sys.argv:
    senaryolar = ["S1"]
    seedler = [42]
    sure = 60

sonuclar.mkdir(parents=True, exist_ok=True)

deney_sayisi = len(senaryolar) * len(algoritmalar) * len(seedler)
sayac = 0
ozetler = []

for senaryo in senaryolar:

    for seed in seedler:

        for algoritma in algoritmalar:

            sayac += 1

            print(f"\nDeney {sayac}/{deney_sayisi}")
            print(senaryo, algoritma, seed)

            desen = f"{senaryo}-{algoritma}-{seed}-*_istatistik.xml"

            eski_dosyalar = set(sonuclar.glob(desen))

            subprocess.run([
                sys.executable,
                str(simulation / "trafik_verisi.py"),
                senaryo,
                str(sure),
                algoritma,
                "--seed", str(seed),
                "--deneme"
            ], check=True)

            yeni_dosyalar = set(sonuclar.glob(desen)) - eski_dosyalar

            if len(yeni_dosyalar) != 1:
                raise RuntimeError("Yeni deney dosyası bulunamadı.")

            istatistik = yeni_dosyalar.pop()

            kok = ET.parse(istatistik).getroot()

            araclar = kok.find("vehicles")
            bilgiler = kok.find("vehicleTripStatistics")

            deney_adi = istatistik.name.replace(
                "_istatistik.xml", ""
            )

            yolculuk = ET.parse(
                sonuclar / f"{deney_adi}_yolculuk.xml"
            ).getroot()

            tamamlanan = sum(
                float(arac.get("arrival", "-1")) >= 0
                for arac in yolculuk.findall("tripinfo")
            )

            toplam_co2 = sum(
                float(e.get("CO2_abs", "0"))
                for e in yolculuk.findall("tripinfo/emissions")
            ) / 1000000

            kuyruklar = defaultdict(int)

            with open(
                sonuclar / f"{deney_adi}_trafik.jsonl",
                encoding="utf-8"
            ) as dosya:

                for satir in dosya:

                    veri = json.loads(satir)
                    zaman = veri["simulasyon_zamani"]

                    kuyruklar[zaman] += veri["kuyruk_uzunlugu"]

            ozetler.append({
                "deney_id": deney_adi,
                "senaryo": senaryo,
                "algoritma": algoritma,
                "seed": seed,
                "simulasyon_suresi": sure,
                "arac_sayisi": araclar.get("inserted"),
                "tamamlanan": tamamlanan,
                "yolda_kalan": araclar.get("running"),
                "giris_bekleyen": araclar.get("waiting"),
                "ortalama_bekleme_sn": bilgiler.get("waitingTime"),
                "ortalama_yolculuk_sn": bilgiler.get("duration"),
                "ortalama_hiz_m_s": bilgiler.get("speed"),
                "zaman_kaybi_sn": bilgiler.get("timeLoss"),
                "ortalama_kuyruk": round(
                    sum(kuyruklar.values()) / len(kuyruklar), 2
                ),
                "maksimum_kuyruk": max(kuyruklar.values()),
                "toplam_co2_kg": round(toplam_co2, 2),
                "toplam_durma_sayisi": sum(
                int(arac.get("waitingCount", "0"))
                 for arac in yolculuk.findall("tripinfo")),
                "throughput_arac_saat": round(tamamlanan * 3600 / sure, 2)
            })

# sonuçları CSV dosyasına kaydet
tarih = datetime.now().strftime("%Y%m%d-%H%M%S")
cikti = sonuclar / f"deney_ozetleri-{tarih}.csv"

with open(cikti, "w", newline="", encoding="utf-8-sig") as dosya:

    yazici = csv.DictWriter(
        dosya,
        fieldnames=ozetler[0].keys(),
        delimiter=";"
    )

    yazici.writeheader()
    yazici.writerows(ozetler)

print(f"\n{deney_sayisi} deney tamamlandı.")
print(f"Sonuç dosyası: {cikti}")