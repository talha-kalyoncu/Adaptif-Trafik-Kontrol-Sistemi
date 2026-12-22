import json
import xml.etree.ElementTree as ET
from pathlib import Path

klasor = Path(__file__).resolve().parent

with open(klasor / "kavsaklar.json", encoding="utf-8") as dosya:
    kavsaklar = json.load(dosya)

kimlikler = {v: k for k, v in kavsaklar.items()}

ag = ET.parse(klasor / "network/nuhkuyusu.net.xml")
rotalar = ET.parse(klasor / "routes/koridor_test.rou.xml")

# trafik ışığı kontrollü yol bağlantıları
baglantilar = {}

for c in ag.findall("connection"):
    tls = c.get("tl")

    if tls in kimlikler:
        baglantilar.setdefault(
            (c.get("from"), c.get("to")), set()
        ).add(kimlikler[tls])

# araçların geçtiği hedef kavşaklar
for arac in rotalar.findall("vehicle"):
    yollar = arac.find("route").get("edges").split()
    gecilenler = []

    for a, b in zip(yollar, yollar[1:]):
        for kavsak in sorted(baglantilar.get((a, b), set())):
            if kavsak not in gecilenler:
                gecilenler.append(kavsak)

    print(arac.get("id"), ":", " -> ".join(gecilenler))