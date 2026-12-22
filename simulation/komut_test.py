import os
import sys
import json
from pathlib import Path

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci
from komut_kontrol import KomutKontrol

klasor = Path(__file__).resolve().parent

with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)

traci.start([
    "sumo",
    "-c", str(klasor / "s1.sumocfg"),
    "--no-step-log", "true"
])

try:

    kontrol = KomutKontrol(kavsaklar, "komut-test")

    komut = {
        "deney_id": "komut-test",
        "pencere_bitis": 20,
        "faz_sureleri": {
            "K1": [30, 5, 30, 5],
            "K2": [40, 5, 30, 5, 20, 5],
            "K3": [55, 5, 25, 5, 10, 5],
            "K4": [60, 5, 35, 5],
            "K5": [30, 5, 10, 5, 10, 5]
        }
    }

    for adim in range(210):

        traci.simulationStep()

        zaman = traci.simulation.getTime()

        # Kafka'dan komut gelmiş gibi davran
        if zaman == 20:

            kabul = kontrol.komut_al(komut, zaman)

            print("Komut kabul edildi:", kabul)

        olaylar = kontrol.uygula(zaman)

        for olay in olaylar:
            print(json.dumps(olay, ensure_ascii=False))

    print("Komut testi tamamlandı.")

finally:
    traci.close()