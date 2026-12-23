import sys
import json
from pathlib import Path
from collections import defaultdict

proje = Path(__file__).resolve().parent.parent
simulation = proje / "simulation"

sys.path.insert(0, str(simulation))

from adaptif_kontrol import (
    faz_yogunluklarini_guncelle,
    sure_belirle
)

# kavşakların faz bilgilerini yükle
with open(
    simulation / "faz_bilgileri.json",
    encoding="utf-8"
) as dosya:

    fazlar = {
        kavsak: {
            int(faz): bilgi
            for faz, bilgi in bilgiler.items()
        }
        for kavsak, bilgiler in json.load(dosya).items()
    }


def karar_uret(analizler, durumlar):

    # yoğunluk durumlarını güncelle
    faz_yogunluklarini_guncelle(
        analizler, fazlar, durumlar
    )

    plan = {}

    # her kavşak için faz sürelerini hesapla
    for kavsak, bilgiler in fazlar.items():

        plan[kavsak] = []

        for faz, bilgi in sorted(bilgiler.items()):

            sure = bilgi["sure"]

            if bilgi["tur"] == "yesil":

                durum = durumlar.get(
                    (kavsak, faz),
                    {"mevcut": "orta"}
                )

                sure = sure_belirle(
                    sure, durum["mevcut"]
                )

            plan[kavsak].append(sure)

    # K3 ve K4 koordinasyonu
    ana_yol = min(55, max(
        plan["K3"][0],
        plan["K4"][0]
    ))

    yan_yol = plan["K3"][2]
    donus = plan["K3"][4]

    if yan_yol + donus > 35:

        yan_yol = max(10, min(25, round(
            35 * yan_yol / (yan_yol + donus)
        )))

        donus = 35 - yan_yol

    plan["K3"] = [
        ana_yol, 5, yan_yol, 5, donus, 5
    ]

    plan["K4"] = [
        ana_yol + 5, 5, yan_yol + donus, 5
    ]

    return {
        "deney_id": analizler[0]["deney_id"],
        "pencere_bitis": analizler[0]["pencere_bitis"],
        "faz_sureleri": plan
    }


# yerel analiz dosyasıyla karar servisini test et
if __name__ == "__main__":

    pencereler = defaultdict(list)
    deney_durumlari = {}

    with open(
        simulation / "trafik_analiz.jsonl",
        encoding="utf-8"
    ) as dosya:

        for satir in dosya:

            veri = json.loads(satir)

            anahtar = (
                veri["deney_id"],
                veri["pencere_bitis"]
            )

            pencereler[anahtar].append(veri)

    for anahtar, analizler in sorted(pencereler.items()):

        # 29 farklı şeridin analizi tamamlanmış olmalı
        seritler = {
            (v["kavsak_id"], v["serit_id"])
            for v in analizler
        }

        if len(seritler) != 29 or len(analizler) != 29:
            continue

        deney_id = anahtar[0]

        durumlar = deney_durumlari.setdefault(deney_id, {})

        karar = karar_uret(analizler, durumlar)

        print(json.dumps(
            karar,
            ensure_ascii=False,
            indent=2
        ))