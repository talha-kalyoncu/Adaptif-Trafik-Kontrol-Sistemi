import os
import sys
import json
from pathlib import Path
from datetime import datetime, timedelta, timezone

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci
from simulasyon_kontrol import kontrol_hazirla, kontrol_et
from koordinasyon import (
    sabit_koordinasyon,
    koordinasyon_hazirla,
    koordineli_kontrol_et
)

klasor = Path(__file__).resolve().parent

# senaryo, süre ve algoritma seçimi
senaryo = sys.argv[1].upper()
sure = int(sys.argv[2])
algoritma = sys.argv[3] if len(sys.argv) > 3 else "sabit"

baslangic = datetime.now(timezone.utc).replace(microsecond=0)
baslangic = baslangic - timedelta(seconds=baslangic.second % 10)

deney_id = f"{senaryo}-{algoritma}-42-{datetime.now().strftime('%Y%m%d-%H%M%S')}"

with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)


# şerit bazlı trafik verilerini oku
def serit_verisi(kavsak, kimlik, serit, zaman):

    araclar = traci.lane.getLastStepVehicleIDs(serit)
    arac_sayisi = len(araclar)

    ortalama_bekleme = 0
    ortalama_hiz = None

    if arac_sayisi > 0:

        toplam_bekleme = 0

        for arac in araclar:
            toplam_bekleme += traci.vehicle.getWaitingTime(arac)

        ortalama_bekleme = round(toplam_bekleme / arac_sayisi, 2)
        ortalama_hiz = round(
            traci.lane.getLastStepMeanSpeed(serit), 2
        )

    olcum_zamani = baslangic + timedelta(seconds=zaman)

    veri = {
        "deney_id": deney_id,
        "senaryo": senaryo,
        "algoritma": algoritma,
        "olcum_zamani": olcum_zamani.isoformat().replace("+00:00", "Z"),
        "simulasyon_zamani": zaman,
        "kavsak_id": kavsak,
        "serit_id": serit,
        "arac_sayisi": arac_sayisi,
        "kuyruk_uzunlugu": traci.lane.getLastStepHaltingNumber(serit),
        "ortalama_bekleme_sn": ortalama_bekleme,
        "ortalama_hiz_m_s": ortalama_hiz,
        "doluluk_yuzde": round(
            traci.lane.getLastStepOccupancy(serit), 2
        ),
        "co2_mg_s": round(
            traci.lane.getCO2Emission(serit), 2
        ),
        "faz": traci.trafficlight.getPhase(kimlik)
    }

    return veri


# seçilen senaryoyu başlat
config = klasor / f"{senaryo.lower()}.sumocfg"

sonuc_klasoru = klasor / "sonuclar"
sonuc_klasoru.mkdir(exist_ok=True)

deney_adi = f"{senaryo}-{algoritma}"

traci.start([
    "sumo",
    "-c", str(config),
    "--no-step-log", "true",
    "--duration-log.statistics", "true",
    "--statistic-output",
    str(sonuc_klasoru / f"{deney_adi}_istatistik.xml"),
    "--tripinfo-output",
    str(sonuc_klasoru / f"{deney_adi}_yolculuk.xml"),
    "--tripinfo-output.write-unfinished", "true",
    "--device.emissions.probability", "1.0"
])

try:

    kontrol = None

    # adaptif kontrol seçildiyse algoritmayı hazırla
    if algoritma in ["adaptif", "adaptif_koordineli"]:
        kontrol = kontrol_hazirla(kavsaklar)

    # koordineli sistemleri hazırla
    if algoritma == "sabit_koordineli":
        sabit_koordinasyon(kavsaklar)

    elif algoritma == "adaptif_koordineli":
        koordinasyon_hazirla(kavsaklar, kontrol)

    seritler = {}

    for ad, kimlik in kavsaklar.items():

        seritler[ad] = sorted(set(
            traci.trafficlight.getControlledLanes(kimlik)
        ))

    kayit_sayisi = 0

    with open(
        sonuc_klasoru / f"{deney_adi}_trafik.jsonl",
        "w",
        encoding="utf-8"
    ) as cikti:

        for adim in range(sure):

            traci.simulationStep()
            zaman = traci.simulation.getTime()

            anlik_veriler = []

            for ad, kimlik in kavsaklar.items():

                for serit in seritler[ad]:

                    veri = serit_verisi(ad, kimlik, serit, zaman)

                    anlik_veriler.append(veri)

                    cikti.write(
                        json.dumps(veri, ensure_ascii=False) + "\n"
                    )

                    kayit_sayisi += 1

            # seçilen adaptif algoritmayı çalıştır
            if algoritma == "adaptif_koordineli":

                koordineli_kontrol_et(
                    kontrol, kavsaklar, zaman, anlik_veriler
                )

            elif kontrol is not None:

                kontrol_et(
                    kontrol, kavsaklar, zaman, anlik_veriler
                )

            if (adim + 1) % 30 == 0:
                print(f"Zaman: {zaman} | Kayıt: {kayit_sayisi}")

    print("Veri toplama tamamlandı.")

finally:
    traci.close()