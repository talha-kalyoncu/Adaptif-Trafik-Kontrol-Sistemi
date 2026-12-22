import os
import sys
import json
from pathlib import Path

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci

klasor = Path(__file__).resolve().parent

# kavşak kimliklerini oku
with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)

traci.start(["sumo", "-c", str(klasor / "nuhkuyusu.sumocfg")])

try:
    # her kavşağın kontrol ettiği şeritleri belirle
    seritler = {}

    for ad, kimlik in kavsaklar.items():
        seritler[ad] = sorted(set(
            traci.trafficlight.getControlledLanes(kimlik)
        ))

    for ad, liste in seritler.items():
        print(f"{ad}: {len(liste)} şerit")

    # simülasyonu 60 saniye çalıştır
    for adim in range(60):
        traci.simulationStep()

        # her 5 saniyede bir veri oku
        if (adim + 1) % 5 != 0:
            continue

        print(f"\nSimülasyon zamanı: {traci.simulation.getTime()}")

        for ad, liste in seritler.items():

            arac_sayisi = sum(
                traci.lane.getLastStepVehicleNumber(s)
                for s in liste
            )

            kuyruk = sum(
                traci.lane.getLastStepHaltingNumber(s)
                for s in liste
            )

            faz = traci.trafficlight.getPhase(kavsaklar[ad])

            print(
                f"{ad} | Araç: {arac_sayisi} | "
                f"Kuyruk: {kuyruk} | Faz: {faz}"
            )

finally:
    traci.close()