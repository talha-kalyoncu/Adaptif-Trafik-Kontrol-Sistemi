import json
import os

from kafka import KafkaProducer


class TrafikProducer:

    def __init__(self):

        self.topic = os.getenv(
            "KAFKA_HAM_TOPIC", "traffic.raw"
        )

        self.producer = KafkaProducer(
            bootstrap_servers=os.getenv(
                "KAFKA_ADRESI", "localhost:9092"
            ),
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

    def kapat(self):
        self.producer.close()