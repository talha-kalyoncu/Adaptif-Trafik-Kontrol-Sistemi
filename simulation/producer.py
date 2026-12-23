import json
import os

from kafka import KafkaProducer


class TrafikProducer:

    def __init__(self):

        self.bootstrap = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            os.getenv("KAFKA_ADRESI", "localhost:9092"),
        )
        self.topic = os.getenv(
            "TOPIC_RAW",
            os.getenv("KAFKA_HAM_TOPIC", "traffic.raw"),
        )
        self.events_topic = os.getenv("TOPIC_EVENTS", "traffic.events")

        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            value_serializer=lambda veri: json.dumps(
                veri, ensure_ascii=False
            ).encode("utf-8"),
            acks="all"
        )

    def gonder(self, veriler):

        mesajlar = []

        for veri in veriler:

            anahtar = (
                f"{veri['deney_id']}:"
                f"{veri['kavsak_id']}:"
                f"{veri['serit_id']}"
            )

            mesaj = self.producer.send(
                self.topic,
                key=anahtar.encode("utf-8"),
                value=veri
            )

            mesajlar.append(mesaj)

        # Mesajların Kafka tarafından alındığını doğrula
        for mesaj in mesajlar:
            mesaj.get(timeout=10)

    def olay_gonder(self, olaylar):

        mesajlar = []

        for olay in olaylar:

            anahtar = f"{olay.get('deney_id', '')}:{olay.get('kavsak_id', '')}"

            mesaj = self.producer.send(
                self.events_topic,
                key=anahtar.encode("utf-8"),
                value=olay
            )

            mesajlar.append(mesaj)

        for mesaj in mesajlar:
            mesaj.get(timeout=10)

    def kapat(self):
        self.producer.close()
