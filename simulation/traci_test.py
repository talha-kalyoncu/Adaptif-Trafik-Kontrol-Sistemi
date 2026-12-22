import os
import sys
from pathlib import Path

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci

# sumo yapılandırma dosyası
config = Path(__file__).resolve().parent / "nuhkuyusu.sumocfg"

traci.start(["sumo", "-c", str(config)])

try:
    print("SUMO bağlantısı başarılı!")

    # trafik ışıklarının kimliklerini al
    trafik_isiklari = traci.trafficlight.getIDList()

    print("Toplam trafik ışığı:", len(trafik_isiklari))

    for i, isik in enumerate(trafik_isiklari, start=1):
        print(f"{i}. {isik}")

    # simülasyonu 10 adım ilerlet
    for _ in range(10):
        traci.simulationStep()

    print("Simülasyon zamanı:", traci.simulation.getTime())

finally:
    traci.close()