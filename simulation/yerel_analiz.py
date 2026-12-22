import json
from pathlib import Path

klasor = Path(__file__).resolve().parent


def analiz_et(kayitlar, baslangic, bitis):

    gruplar = {}

    for veri in kayitlar:
        anahtar = (
            veri["deney_id"],
            veri["kavsak_id"],
            veri["serit_id"]
        )

        if anahtar not in gruplar:
            gruplar[anahtar] = []

        gruplar[anahtar].append(veri)

    sonuclar = []

    for liste in gruplar.values():

        ilk = liste[0]
        adet = len(liste)

        toplam_arac = sum(v["arac_sayisi"] for v in liste)
        kuyruklar = [v["kuyruk_uzunlugu"] for v in liste]

        toplam_bekleme = sum(
            v["ortalama_bekleme_sn"] * v["arac_sayisi"]
            for v in liste
        )

        toplam_hiz = sum(
            (v["ortalama_hiz_m_s"] or 0) * v["arac_sayisi"]
            for v in liste
        )

        sonuc = {
            "deney_id": ilk["deney_id"],
            "senaryo": ilk["senaryo"],
            "algoritma": ilk["algoritma"],
            "kavsak_id": ilk["kavsak_id"],
            "serit_id": ilk["serit_id"],
            "pencere_baslangic": baslangic,
            "pencere_bitis": bitis,
            "ortalama_arac_sayisi": round(toplam_arac / adet, 2),
            "ortalama_kuyruk": round(sum(kuyruklar) / adet, 2),
            "maksimum_kuyruk": max(kuyruklar),
            "ortalama_bekleme_sn": round(
                toplam_bekleme / toplam_arac, 2
            ) if toplam_arac else 0,
            "ortalama_hiz_m_s": round(
                toplam_hiz / toplam_arac, 2
            ) if toplam_arac else None,
            "ortalama_doluluk_yuzde": round(
                sum(v["doluluk_yuzde"] for v in liste) / adet, 2
            )
        }

        sonuclar.append(sonuc)

    return sonuclar


# yerel json dosyasını analiz ederek test et
if __name__ == "__main__":

    pencereler = {}

    with open(
        klasor / "trafik_verileri.jsonl",
        encoding="utf-8"
    ) as dosya:

        for satir in dosya:

            veri = json.loads(satir)
            zaman = int(veri["simulasyon_zamani"])
            baslangic = (zaman // 10) * 10

            if baslangic not in pencereler:
                pencereler[baslangic] = []

            pencereler[baslangic].append(veri)

    toplam_kayit = 0

    with open(
        klasor / "trafik_analiz.jsonl",
        "w",
        encoding="utf-8"
    ) as cikti:

        for baslangic, kayitlar in pencereler.items():

            zamanlar = set(
                v["simulasyon_zamani"] for v in kayitlar
            )

            # tamamlanmamış pencereleri atla
            if len(zamanlar) < 10:
                continue

            sonuclar = analiz_et(
                kayitlar, baslangic, baslangic + 10
            )

            for sonuc in sonuclar:

                cikti.write(json.dumps(sonuc) + "\n")
                toplam_kayit += 1

    print("Analiz tamamlandı.")
    print("Toplam analiz kaydı:", toplam_kayit)