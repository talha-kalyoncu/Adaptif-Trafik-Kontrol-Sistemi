import xml.etree.ElementTree as ET
from pathlib import Path

klasor = Path(__file__).resolve().parent
routes = klasor / "routes"

# doğruladığımız ana cadde rotalarını oku
rota_xml = ET.parse(routes / "koridor_test.rou.xml")

rotalar = {
    arac.get("id"): arac.find("route").get("edges")
    for arac in rota_xml.findall("vehicle")
}

senaryolar = {
    "s1": [(0, 1800, 600, 600)],
    "s2": [
        (0, 600, 600, 600),
        (600, 1200, 1600, 900),
        (1200, 1800, 600, 600)
    ],
    "s3": [(0, 1800, 600, 600)]
}

for senaryo, araliklar in senaryolar.items():

    kok = ET.Element("routes")

    for ad, yollar in rotalar.items():
        ET.SubElement(kok, "route", id=ad, edges=yollar)

    for i, (baslangic, bitis, ab, ba) in enumerate(araliklar):

        for yon, miktar in [("A_B", ab), ("B_A", ba)]:

            ET.SubElement(
                kok,
                "flow",
                id=f"{yon}_{i}",
                route=yon,
                begin=str(baslangic),
                end=str(bitis),
                vehsPerHour=str(miktar),
                departLane="best"
            )

    ET.indent(kok)

    ET.ElementTree(kok).write(
        routes / f"{senaryo}.rou.xml",
        encoding="utf-8",
        xml_declaration=True
    )

    ek_dosya = (
        '<additional-files value="s3_yol_calismasi.add.xml"/>'
        if senaryo == "s3" else ""
    )
    # senaryo yapılandırmasını oluştur
    config = f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <input>
        <net-file value="network/nuhkuyusu.net.xml"/>
        <route-files value="routes/{senaryo}.rou.xml,routes/arka_plan.rou.xml"/>
                {ek_dosya}
    </input>
    <time>
        <begin value="0"/>
        <end value="2400"/>
    </time>
    <random_number>
        <seed value="42"/>
    </random_number>
</configuration>
"""

    (klasor / f"{senaryo}.sumocfg").write_text(
        config, encoding="utf-8"
    )

    print(f"{senaryo.upper()} oluşturuldu.")