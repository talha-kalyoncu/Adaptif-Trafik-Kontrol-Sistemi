import traci

from adaptif_kontrol import sure_belirle
from simulasyon_kontrol import kontrol_et


def sabit_koordinasyon(kavsaklar):

    kimlik = kavsaklar["K4"]

    program = traci.trafficlight.getAllProgramLogics(kimlik)[0]

    program.phases[0].duration = 50

    traci.trafficlight.setProgramLogic(kimlik, program)
    traci.trafficlight.setPhase(kimlik, 0)
    traci.trafficlight.setPhaseDuration(kimlik, 50)


def koordinasyon_hazirla(kavsaklar, kontrol):

    kontrol["koordinasyon"] = {
        "K3": [40, 5, 20, 5, 15, 5],
        "K4": [45, 5, 35, 5]
    }

    kontrol["koordinasyon_son_faz"] = {
        "K3": 0,
        "K4": 0
    }

    for ad, sureler in kontrol["koordinasyon"].items():

        traci.trafficlight.setPhaseDuration(
            kavsaklar[ad], sureler[0]
        )


def faz_suresi(kontrol, kavsak, faz):

    normal_sure = kontrol["fazlar"][kavsak][faz]["sure"]

    durum = kontrol["durumlar"].get(
        (kavsak, faz), {"mevcut": "orta"}
    )

    return sure_belirle(normal_sure, durum["mevcut"])


def koordineli_kontrol_et(kontrol, kavsaklar, zaman, veriler):

    # K1, K2 ve K5 eski algoritmayla çalışır
    bagimsiz = {
        ad: kimlik
        for ad, kimlik in kavsaklar.items()
        if ad not in ["K3", "K4"]
    }

    kontrol_et(kontrol, bagimsiz, zaman, veriler)

    fazlar = {
        ad: traci.trafficlight.getPhase(kavsaklar[ad])
        for ad in ["K3", "K4"]
    }

    son_fazlar = kontrol["koordinasyon_son_faz"]

    # Yeni ortak döngü başladığında süreleri belirle
    if fazlar["K3"] == 0 and son_fazlar["K3"] != 0:

        if fazlar["K4"] != 0 or son_fazlar["K4"] == 0:
            raise RuntimeError("K3 ve K4 senkronizasyonu bozuldu.")

        ana_yol = min(55, max(
            faz_suresi(kontrol, "K3", 0),
            faz_suresi(kontrol, "K4", 0)
        ))

        yan_yol = faz_suresi(kontrol, "K3", 2)
        donus = faz_suresi(kontrol, "K3", 4)

        # Yan yol ve dönüş sürelerinin toplamını sınırla
        if yan_yol + donus > 35:

            yan_yol = max(10, min(25, round(
                35 * yan_yol / (yan_yol + donus)
            )))

            donus = 35 - yan_yol

        kontrol["koordinasyon"] = {
            "K3": [ana_yol, 5, yan_yol, 5, donus, 5],
            "K4": [ana_yol + 5, 5, yan_yol + donus, 5]
        }

        print(f"[{zaman}] K3-K4 ortak faz planı:")
        print(kontrol["koordinasyon"])

    # Yeni faza geçildiğinde planlanan süreyi uygula
    for ad, faz in fazlar.items():

        if faz != son_fazlar[ad]:

            sure = kontrol["koordinasyon"][ad][faz]

            gecen = traci.trafficlight.getSpentDuration(
                kavsaklar[ad]
            )

            traci.trafficlight.setPhaseDuration(
                kavsaklar[ad], max(1, sure - gecen)
            )

    kontrol["koordinasyon_son_faz"] = fazlar