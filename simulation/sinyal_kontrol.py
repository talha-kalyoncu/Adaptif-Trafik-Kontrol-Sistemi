import os
import sys
import json
from pathlib import Path

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci

klasor = Path(__file__).resolve().parent


def fazlari_oku(kimlik):

    programlar = traci.trafficlight.getAllProgramLogics(kimlik)
    aktif_program = traci.trafficlight.getProgram(kimlik)

    program = next(
        p for p in programlar if p.programID == aktif_program
    )

    baglantilar = traci.trafficlight.getControlledLinks(kimlik)

    fazlar = {}

    for i, faz in enumerate(program.phases):

        yesil_seritler = set()
        sari_var = False

        for j, grup in enumerate(baglantilar):

            if not grup:
                continue

            durum = faz.state[j]

            if durum in ["y", "Y"]:
                sari_var = True

            if durum in ["G", "g"]:

                for baglanti in grup:
                    yesil_seritler.add(baglanti[0])

        if sari_var:
            tur = "gecis"

        elif yesil_seritler:
            tur = "yesil"

        else:
            tur = "kirmizi"

        fazlar[i] = {
            "sure": faz.duration,
            "tur": tur,
            "durum": faz.state,
            "yesil_seritler": sorted(yesil_seritler)
        }

    return fazlar


if __name__ == "__main__":

    with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
        kavsaklar = json.load(dosya)

    traci.start(["sumo", "-c", str(klasor / "s1.sumocfg")])

    try:
        for ad, kimlik in kavsaklar.items():

            print(f"\n--- {ad} ---")

            fazlar = fazlari_oku(kimlik)

            for numara, bilgi in fazlar.items():

                print(
                    f"Faz {numara} | "
                    f"Süre: {bilgi['sure']} | "
                    f"Tür: {bilgi['tur']} | "
                    f"Yeşil şerit: {len(bilgi['yesil_seritler'])}"
                )

    finally:
        traci.close()