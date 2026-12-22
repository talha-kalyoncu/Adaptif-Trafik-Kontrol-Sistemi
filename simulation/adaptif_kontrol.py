# yoğunluk seviyesini belirle
def yogunluk_belirle(kuyruk, mevcut):

    if kuyruk >= 4:
        return "yuksek"

    if kuyruk <= 1:
        return "dusuk"

    # hysteresis ile gereksiz geçişleri önle
    if mevcut == "yuksek" and kuyruk > 3:
        return "yuksek"

    if mevcut == "dusuk" and kuyruk < 2:
        return "dusuk"

    return "orta"


# ardışık analiz sonuçlarını kontrol et
def durum_guncelle(kuyruk, durum):

    aday = yogunluk_belirle(kuyruk, durum["mevcut"])

    if aday == durum["mevcut"]:
        durum["tekrar"] = 0
        durum["aday"] = aday

    elif aday == durum["aday"]:
        durum["tekrar"] += 1

    else:
        durum["aday"] = aday
        durum["tekrar"] = 1

    if durum["tekrar"] >= 2:
        durum["mevcut"] = aday
        durum["tekrar"] = 0

    return durum["mevcut"]


# yoğunluğa göre yeşil süreyi belirle
def sure_belirle(normal_sure, yogunluk):

    if yogunluk == "dusuk":
        yeni_sure = normal_sure - 10

    elif yogunluk == "yuksek":
        yeni_sure = normal_sure + 15

    else:
        yeni_sure = normal_sure

    return max(10, min(55, yeni_sure))

# analiz sonuçlarından fazların yoğunluk durumunu güncelle
def faz_yogunluklarini_guncelle(analizler, tum_fazlar, durumlar):

    kuyruklar = {
        (veri["kavsak_id"], veri["serit_id"]): veri["ortalama_kuyruk"]
        for veri in analizler
    }

    for kavsak, fazlar in tum_fazlar.items():

        for faz, bilgi in fazlar.items():

            if bilgi["tur"] != "yesil":
                continue

            seritler = bilgi["yesil_seritler"]

            if not seritler:
                continue

            if not all((kavsak, s) in kuyruklar for s in seritler):
                continue

            kuyruk = max(
                kuyruklar[(kavsak, serit)]
                for serit in seritler
            )

            anahtar = (kavsak, faz)

            if anahtar not in durumlar:
                durumlar[anahtar] = {
                    "mevcut": "orta",
                    "aday": "orta",
                    "tekrar": 0
                }

            durum_guncelle(kuyruk, durumlar[anahtar])

# karar mekanizmasını test et
if __name__ == "__main__":

    durum = {
        "mevcut": "orta",
        "aday": "orta",
        "tekrar": 0
    }

    kuyruklar = [0, 1, 5, 6, 7, 3.5, 4, 3, 2]

    for kuyruk in kuyruklar:

        yogunluk = durum_guncelle(kuyruk, durum)
        yeni_sure = sure_belirle(40, yogunluk)

        print(
            f"Kuyruk: {kuyruk} | "
            f"Yoğunluk: {yogunluk} | "
            f"Yeşil süre: {yeni_sure}"
        )