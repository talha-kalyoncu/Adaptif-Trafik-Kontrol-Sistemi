import traci

from sinyal_kontrol import fazlari_oku


class KomutKontrol:

    def __init__(self, kavsaklar, deney_id, cooldown_sn=20):

        self.kavsaklar = kavsaklar
        self.deney_id = deney_id

        self.cooldown_sn = cooldown_sn

        self.son_degisim = {
            ad: float("-inf")
            for ad in kavsaklar
        }

        self.fazlar = {
            ad: fazlari_oku(kimlik)
            for ad, kimlik in kavsaklar.items()
        }

        self.son_fazlar = {
            ad: traci.trafficlight.getPhase(kimlik)
            for ad, kimlik in kavsaklar.items()
        }

        # başlangıç planları
        self.bekleyen_plan = {
            ad: [
                bilgi["sure"]
                for _, bilgi in sorted(bilgiler.items())
            ]
            for ad, bilgiler in self.fazlar.items()
        }

        self.bekleyen_plan["K3"] = [40, 5, 20, 5, 15, 5]
        self.bekleyen_plan["K4"] = [45, 5, 35, 5]

        self.aktif_plan = {
            ad: sureler.copy()
            for ad, sureler in self.bekleyen_plan.items()
        }

        self.son_pencere = 0
        self.aktif_ortak_pencere = 0

        for ad in ["K3", "K4"]:

            traci.trafficlight.setPhaseDuration(
                kavsaklar[ad], self.aktif_plan[ad][0]
            )

    # gelen komutu doğrula
    def komut_al(self, komut, zaman):

        if komut["deney_id"] != self.deney_id:
            return False

        pencere = komut["pencere_bitis"]

        if pencere <= self.son_pencere or pencere > zaman:
            return False

        plan = komut["faz_sureleri"]

        if set(plan) != set(self.kavsaklar):
            return False

        for ad, sureler in plan.items():

            if len(sureler) != len(self.fazlar[ad]):
                return False

            for faz, sure in enumerate(sureler):

                bilgi = self.fazlar[ad][faz]

                if bilgi["tur"] == "yesil":

                    ust_sinir = 60 if ad == "K4" else 55

                    if not 10 <= sure <= ust_sinir:
                        return False

                elif sure != bilgi["sure"]:
                    return False

        # K3 ve K4 ortak döngü kontrolü
        if sum(plan["K3"]) != sum(plan["K4"]):
            return False

        if plan["K4"][0] != plan["K3"][0] + 5:
            return False

        self.bekleyen_plan = {
            ad: sureler.copy()
            for ad, sureler in plan.items()
        }

        self.son_pencere = pencere

        print(f"[{zaman}] Yeni sinyal planı kabul edildi.")

        return True

    # güvenli faz geçişinde uygula
    def uygula(self, zaman):

        fazlar = {
            ad: traci.trafficlight.getPhase(kimlik)
            for ad, kimlik in self.kavsaklar.items()
        }

        k3_basladi = (
            fazlar["K3"] == 0 and self.son_fazlar["K3"] != 0
        )

        k4_basladi = (
            fazlar["K4"] == 0 and self.son_fazlar["K4"] != 0
        )

        if k3_basladi != k4_basladi:
            raise RuntimeError("K3-K4 koordinasyonu bozuldu.")

        ortak_degisti = False

        # ortak döngü başladığında yeni planı etkinleştir
        if k3_basladi and k4_basladi:

            plan_degisti = any(
                self.aktif_plan[ad] != self.bekleyen_plan[ad]
                for ad in ["K3", "K4"]
            )

            if (
                plan_degisti
                and zaman - self.son_degisim["K3"] >= self.cooldown_sn
            ):

                for ad in ["K3", "K4"]:
                    self.aktif_plan[ad] = (
                        self.bekleyen_plan[ad].copy()
                    )

                    self.son_degisim[ad] = zaman

                self.aktif_ortak_pencere = self.son_pencere
                ortak_degisti = True

                print(f"[{zaman}] K3-K4 ortak plan degisti.")

        olaylar = []

        for ad, faz in fazlar.items():

            if faz == self.son_fazlar[ad]:
                continue

            bilgi = self.fazlar[ad][faz]

            pencere_ref = 0
            if ad in ["K3", "K4"] and ortak_degisti and faz == 0:
                pencere_ref = self.aktif_ortak_pencere

            # bağımsız kavşaklar
            if ad not in ["K3", "K4"]:

                if bilgi["tur"] != "yesil":
                    continue

                eski_sure = self.aktif_plan[ad][faz]
                yeni_sure = self.bekleyen_plan[ad][faz]

                if eski_sure != yeni_sure:

                    if zaman - self.son_degisim[ad] >= self.cooldown_sn:

                        self.aktif_plan[ad][faz] = yeni_sure
                        self.son_degisim[ad] = zaman
                        pencere_ref = self.son_pencere

                        print(f"[{zaman}] {ad} plan degisti.")

                    else:
                        print(f"[{zaman}] {ad} cooldown aktif.")

            sure = self.aktif_plan[ad][faz]

            gecen = traci.trafficlight.getSpentDuration(
                self.kavsaklar[ad]
            )

            traci.trafficlight.setPhaseDuration(
                self.kavsaklar[ad],
                max(1, sure - gecen)
            )

            olay = {
                "deney_id": self.deney_id,
                "simulasyon_zamani": zaman,
                "kavsak_id": ad,
                "faz": faz,
                "sure": sure,
                "pencere_bitis": pencere_ref
            }

            olaylar.append(olay)

        self.son_fazlar = fazlar

        return olaylar