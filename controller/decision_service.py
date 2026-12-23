import json
import os
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path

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


def _is_adaptive_mode(value):
    return str(value or "").strip().lower() in {
        "adaptif",
        "adaptif_koordineli",
        "adaptive",
    }


def run_kafka_service():
    from kafka import KafkaConsumer, KafkaProducer

    bootstrap = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        os.getenv("KAFKA_ADRESI", "localhost:9092"),
    )
    topic_metrics = os.getenv("TOPIC_METRICS", "traffic.metrics")
    topic_commands = os.getenv("TOPIC_COMMANDS", "traffic.commands")
    group_id = os.getenv(
        "KAFKA_CONSUMER_GROUP_CONTROLLER", "controller-decision-group"
    )
    expected_lanes = int(os.getenv("EXPECTED_LANES", "29"))

    print(
        f"[decision-service] Starting Kafka loop | broker={bootstrap} | "
        f"in={topic_metrics} | out={topic_commands} | expected_lanes={expected_lanes}",
        flush=True,
    )

    consumer = KafkaConsumer(
        topic_metrics,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )

    # (deney_id, pencere_bitis) -> {(kavsak_id, serit_id): record}
    pencereler = defaultdict(dict)
    emitted_windows = set()
    deney_durumlari = {}
    latest_window_by_run = {}

    def _emit_if_ready(deney_id, pencere_bitis):
        key = (deney_id, pencere_bitis)
        if key in emitted_windows:
            return
        analizler = list(pencereler[key].values())
        if not analizler:
            return

        sample = analizler[0]
        mode_val = sample.get("algoritma") or sample.get("mode") or "adaptive"
        emitted_windows.add(key)
        pencereler.pop(key, None)

        if not _is_adaptive_mode(mode_val):
            return

        durumlar = deney_durumlari.setdefault(deney_id, {})
        karar = karar_uret(analizler, durumlar)

        source_ts_ms = max(int(v.get("source_ts_ms") or 0) for v in analizler)
        decided_ts_ms = int(time.time() * 1000)
        karar["decision_id"] = f"dec_{uuid.uuid4().hex[:8]}"
        karar["run_id"] = deney_id
        karar["scenario"] = str(sample.get("scenario") or sample.get("senaryo") or deney_id.split("-")[0])
        karar["mode"] = "adaptive"
        karar["seed"] = int(sample.get("seed", 42))
        karar["source_ts_ms"] = source_ts_ms
        karar["decided_ts_ms"] = decided_ts_ms

        producer.send(topic_commands, key=deney_id.encode("utf-8"), value=karar)
        producer.flush()
        print(
            f"[decision-service] SENT {karar['decision_id']} | run={deney_id} | "
            f"w_end={pencere_bitis}s | lanes={len(analizler)} | "
            f"K3={karar['faz_sureleri']['K3']} | K4={karar['faz_sureleri']['K4']}",
            flush=True,
        )

    try:
        for msg in consumer:
            veri = msg.value
            if not isinstance(veri, dict):
                continue
            deney_id = veri.get("deney_id") or veri.get("run_id")
            kavsak_id = veri.get("kavsak_id") or veri.get("intersection_id")
            serit_id = veri.get("serit_id") or veri.get("direction")
            pencere_bitis = veri.get("pencere_bitis")
            if pencere_bitis is None:
                pencere_bitis = veri.get("window_end_sec")
            if not (deney_id and kavsak_id and serit_id and pencere_bitis is not None):
                continue

            # Ensure Turkish keys exist for adaptif_kontrol.faz_yogunluklarini_guncelle
            veri.setdefault("deney_id", deney_id)
            veri.setdefault("kavsak_id", kavsak_id)
            veri.setdefault("serit_id", serit_id)
            veri.setdefault("pencere_bitis", float(pencere_bitis))
            veri.setdefault("ortalama_kuyruk", veri.get("queue_length", 0.0))

            w_end = float(pencere_bitis)
            key = (deney_id, w_end)
            if key in emitted_windows:
                continue

            pencereler[key][(kavsak_id, serit_id)] = veri

            # Flush previous incomplete window (>=15 lanes) when a newer window arrives
            prev_w = latest_window_by_run.get(deney_id)
            if prev_w is not None and w_end > prev_w:
                prev_key = (deney_id, prev_w)
                if prev_key in pencereler and len(pencereler[prev_key]) >= 15:
                    _emit_if_ready(deney_id, prev_w)
            latest_window_by_run[deney_id] = max(prev_w, w_end) if prev_w is not None else w_end

            if len(pencereler[key]) >= expected_lanes:
                _emit_if_ready(deney_id, w_end)
    finally:
        consumer.close()
        producer.close()


# yerel analiz dosyasıyla karar servisini test et
if __name__ == "__main__":

    if "--kafka" in sys.argv[1:] or os.getenv("KAFKA_MODE", "0") == "1":
        run_kafka_service()
    else:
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
