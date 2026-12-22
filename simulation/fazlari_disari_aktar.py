import os
import sys
import json
from pathlib import Path

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci
from sinyal_kontrol import fazlari_oku

klasor = Path(__file__).resolve().parent

with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)

traci.start([
    "sumo",
    "-c", str(klasor / "s1.sumocfg"),
    "--no-step-log", "true"
])

try:

    faz_bilgileri = {}

    for ad, kimlik in kavsaklar.items():

        faz_bilgileri[ad] = fazlari_oku(kimlik)

    with open(
        klasor / "faz_bilgileri.json",
        "w",
        encoding="utf-8"
    ) as dosya:

        json.dump(
            faz_bilgileri,
            dosya,
            ensure_ascii=False,
            indent=4
        )

    print("Faz bilgileri kaydedildi.")

finally:
    traci.close()