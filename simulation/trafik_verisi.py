import os
import sys
import json
import time
from pathlib import Path
from datetime import datetime, timedelta, timezone

if os.environ.get("SUMO_HOME"):
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci
from simulasyon_kontrol import kontrol_hazirla, kontrol_et
from koordinasyon import (
    sabit_koordinasyon,
    koordinasyon_hazirla,
    koordineli_kontrol_et
)

klasor = Path(__file__).resolve().parent

# çalışma seçenekleri
senaryo = sys.argv[1].upper()
sure = int(sys.argv[2])
algoritma = sys.argv[3] if len(sys.argv) > 3 else "sabit"

kafka_acik = "--kafka" in sys.argv[4:]
gorsel = "--gui" in sys.argv[4:]
deneme = "--deneme" in sys.argv[4:]
seed = 42
step_delay_sec = float(os.getenv("STEP_DELAY_SEC", "0.0"))

if "--seed" in sys.argv[4:]:
    seed = int(sys.argv[sys.argv.index("--seed") + 1])

if "--step-delay" in sys.argv[4:]:
    step_delay_sec = float(sys.argv[sys.argv.index("--step-delay") + 1])

baslangic = datetime.now(timezone.utc).replace(microsecond=0)
baslangic = baslangic - timedelta(seconds=baslangic.second % 10)

deney_id = f"{senaryo}-{algoritma}-{seed}-{datetime.now().strftime('%Y%m%d-%H%M%S')}"

with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)


# şerit verilerini oku
def serit_verisi(kavsak, kimlik, serit, zaman, source_ts_ms):

    araclar = traci.lane.getLastStepVehicleIDs(serit)
    arac_sayisi = len(araclar)

    ortalama_bekleme = 0
    ortalama_hiz = None

    if arac_sayisi > 0:

        toplam_bekleme = 0

        for arac in araclar:
            toplam_bekleme += traci.vehicle.getWaitingTime(arac)

        ortalama_bekleme = round(toplam_bekleme / arac_sayisi, 2)
        ortalama_hiz = round(
            traci.lane.getLastStepMeanSpeed(serit), 2
        )

    olcum_zamani = baslangic + timedelta(seconds=zaman)

    return {
        "deney_id": deney_id,
        "senaryo": senaryo,
        "algoritma": algoritma,
        "seed": seed,
        "olcum_zamani": olcum_zamani.isoformat().replace("+00:00", "Z"),
        "source_ts_ms": source_ts_ms,
        "simulasyon_zamani": zaman,
        "kavsak_id": kavsak,
        "serit_id": serit,
        "arac_sayisi": arac_sayisi,
        "kuyruk_uzunlugu": traci.lane.getLastStepHaltingNumber(serit),
        "ortalama_bekleme_sn": ortalama_bekleme,
        "ortalama_hiz_m_s": ortalama_hiz,
        "doluluk_yuzde": round(
            traci.lane.getLastStepOccupancy(serit), 2
        ),
        "co2_mg_s": round(
            traci.lane.getCO2Emission(serit), 2
        ),
        "faz": traci.trafficlight.getPhase(kimlik)
    }


# senaryo ve sonuç klasörü
config = klasor / f"{senaryo.lower()}.sumocfg"

sonuc_klasoru = klasor / "sonuclar"
deney_adi = f"{senaryo}-{algoritma}"

if kafka_acik or deneme or gorsel or seed != 42:
    sonuc_klasoru = sonuc_klasoru / "denemeler"
    deney_adi = deney_id

sonuc_klasoru.mkdir(parents=True, exist_ok=True)

# SUMO çalışma biçimi
sumo_komutu = ["sumo"]

if gorsel:
    sumo_komutu = ["sumo-gui", "--start"]

traci.start(sumo_komutu + [
    "-c", str(config),
    "--seed", str(seed),
    "--no-step-log", "true",
    "--duration-log.statistics", "true",
    "--statistic-output",
    str(sonuc_klasoru / f"{deney_adi}_istatistik.xml"),
    "--tripinfo-output",
    str(sonuc_klasoru / f"{deney_adi}_yolculuk.xml"),
    "--tripinfo-output.write-unfinished", "true",
    "--device.emissions.probability", "1.0"
])

producer = None
cmd_consumer = None

try:

    use_kafka_closed_loop = (
        kafka_acik and algoritma in ["adaptif", "adaptif_koordineli", "adaptive"]
    )
    komut_kontrol = None
    komut_meta = {}

    # Kafka bağlantısı
    if kafka_acik:

        from producer import TrafikProducer

        producer = TrafikProducer()
        print("Kafka bağlantısı kuruldu.", flush=True)

        if use_kafka_closed_loop:
            from kafka import KafkaConsumer
            from komut_kontrol import KomutKontrol

            komut_kontrol = KomutKontrol(kavsaklar, deney_id)
            cmd_topic = os.getenv("TOPIC_COMMANDS", "traffic.commands")
            cmd_consumer = KafkaConsumer(
                cmd_topic,
                bootstrap_servers=producer.bootstrap,
                group_id=f"sim-cmd-{deney_id}",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            print(
                f"Kapali cevrim Kafka komut dinleyicisi aktif: {cmd_topic}",
                flush=True,
            )

    else:
        print("Yerel çalışma modu aktif.", flush=True)

    kontrol = None

    if not use_kafka_closed_loop:
        if algoritma in ["adaptif", "adaptif_koordineli"]:
            kontrol = kontrol_hazirla(kavsaklar)

        if algoritma == "sabit_koordineli":
            sabit_koordinasyon(kavsaklar)

        elif algoritma == "adaptif_koordineli":
            koordinasyon_hazirla(kavsaklar, kontrol)

    seritler = {}

    for ad, kimlik in kavsaklar.items():

        seritler[ad] = sorted(set(
            traci.trafficlight.getControlledLanes(kimlik)
        ))

    kayit_sayisi = 0

    with open(
        sonuc_klasoru / f"{deney_adi}_trafik.jsonl",
        "w",
        encoding="utf-8"
    ) as cikti:

        for adim in range(sure):
            adim_bas = time.time()
            traci.simulationStep()
            zaman = traci.simulation.getTime()
            source_ts_ms = int(time.time() * 1000)

            anlik_veriler = []

            for ad, kimlik in kavsaklar.items():

                for serit in seritler[ad]:

                    veri = serit_verisi(ad, kimlik, serit, zaman, source_ts_ms)
                    anlik_veriler.append(veri)

                    cikti.write(
                        json.dumps(veri, ensure_ascii=False) + "\n"
                    )

                    kayit_sayisi += 1

            # Kafka'ya ham trafik verisi gönder
            if producer is not None:
                producer.gonder(anlik_veriler)

            # Kapalı çevrim Kafka kontrolü (Spark -> Controller -> Kafka -> KomutKontrol -> Events)
            if use_kafka_closed_loop and cmd_consumer is not None and komut_kontrol is not None:
                kayitlar = cmd_consumer.poll(timeout_ms=0)
                for _tp, msgs in kayitlar.items():
                    for rec in msgs:
                        komut = rec.value
                        if not isinstance(komut, dict):
                            continue
                        if komut_kontrol.komut_al(komut, zaman):
                            p_bitis = float(komut.get("pencere_bitis", 0.0))
                            komut_meta[p_bitis] = {
                                "decision_id": komut.get("decision_id", f"{deney_id}_w{int(p_bitis)}"),
                                "source_ts_ms": int(komut.get("source_ts_ms", 0)),
                                "decided_ts_ms": int(komut.get("decided_ts_ms", 0)),
                            }

                olaylar = komut_kontrol.uygula(zaman)
                if olaylar and producer is not None:
                    applied_ts_ms = int(time.time() * 1000)
                    for olay in olaylar:
                        p_ref = float(olay.get("pencere_bitis", 0.0))
                        meta = komut_meta.get(p_ref, {})
                        olay["run_id"] = deney_id
                        olay["scenario"] = senaryo
                        olay["mode"] = "adaptive"
                        olay["seed"] = seed
                        olay["decision_id"] = meta.get("decision_id", f"{deney_id}_w{int(p_ref)}")
                        olay["source_ts_ms"] = meta.get("source_ts_ms", 0)
                        olay["decided_ts_ms"] = meta.get("decided_ts_ms", 0)
                        olay["applied_ts_ms"] = applied_ts_ms
                        olay["safe_phase_applied"] = True
                    producer.olay_gonder(olaylar)

            # yerel adaptif algoritmayı çalıştır (--kafka olmayan deneylerde)
            elif algoritma == "adaptif_koordineli" and kontrol is not None:

                koordineli_kontrol_et(
                    kontrol, kavsaklar, zaman, anlik_veriler
                )

            elif kontrol is not None:

                kontrol_et(
                    kontrol, kavsaklar, zaman, anlik_veriler
                )

            if (adim + 1) % 30 == 0:
                print(f"Zaman: {zaman} | Kayıt: {kayit_sayisi}", flush=True)

            if step_delay_sec > 0:
                kalan = step_delay_sec - (time.time() - adim_bas)
                if kalan > 0:
                    time.sleep(kalan)

    print("Veri toplama tamamlandı.", flush=True)

finally:

    try:
        if cmd_consumer is not None:
            cmd_consumer.close()
        if producer is not None:
            producer.kapat()

    finally:
        traci.close()
