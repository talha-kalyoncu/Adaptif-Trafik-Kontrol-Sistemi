import traci

from yerel_analiz import analiz_et
from sinyal_kontrol import fazlari_oku

from adaptif_kontrol import (
    faz_yogunluklarini_guncelle,
    sure_belirle
)


def kontrol_hazirla(kavsaklar):

    return {
        "fazlar": {
            ad: fazlari_oku(kimlik)
            for ad, kimlik in kavsaklar.items()
        },
        "son_faz": {
            ad: traci.trafficlight.getPhase(kimlik)
            for ad, kimlik in kavsaklar.items()
        },
        "durumlar": {},
        "pencere": 0,
        "veriler": []
    }


def kontrol_et(kontrol, kavsaklar, zaman, anlik_veriler):

    pencere = (int(zaman) // 10) * 10

    # tamamlanan 10 saniyelik pencereyi analiz et
    if pencere != kontrol["pencere"]:

        zamanlar = set(
            v["simulasyon_zamani"]
            for v in kontrol["veriler"]
        )

        if len(zamanlar) == 10:

            analizler = analiz_et(
                kontrol["veriler"],
                kontrol["pencere"],
                pencere
            )

            faz_yogunluklarini_guncelle(
                analizler,
                kontrol["fazlar"],
                kontrol["durumlar"]
            )

        kontrol["veriler"] = []
        kontrol["pencere"] = pencere

    kontrol["veriler"].extend(anlik_veriler)

    # yalnızca yeni başlayan yeşil fazın süresini değiştir
    for ad, kimlik in kavsaklar.items():

        faz = traci.trafficlight.getPhase(kimlik)

        if faz == kontrol["son_faz"][ad]:
            continue

        kontrol["son_faz"][ad] = faz

        bilgi = kontrol["fazlar"][ad][faz]

        if bilgi["tur"] != "yesil":
            continue

        durum = kontrol["durumlar"].get(
            (ad, faz), {"mevcut": "orta"}
        )

        yogunluk = durum["mevcut"]

        yeni_sure = sure_belirle(
            bilgi["sure"], yogunluk
        )

        gecen_sure = traci.trafficlight.getSpentDuration(kimlik)

        kalan_sure = max(1, yeni_sure - gecen_sure)

        traci.trafficlight.setPhaseDuration(kimlik, kalan_sure)

        print(
            f"[{zaman}] {ad} | "
            f"Faz: {faz} | "
            f"Yoğunluk: {yogunluk} | "
            f"Eski: {bilgi['sure']} sn | "
            f"Yeni: {yeni_sure} sn"
        )