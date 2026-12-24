"""Docker üzerinde ayrı, tekrarlanabilir SUMO/Kafka/Spark deneyleri."""
import argparse
import base64
import csv
import json
import os
import re
import subprocess
import time
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def compose(*args, check=True, capture=False):
    return subprocess.run(['docker', 'compose', *map(str, args)], cwd=ROOT,
                          check=check, capture_output=capture, text=capture,
                          encoding='utf-8' if capture else None)


def env_file():
    env = {}
    for line in (ROOT / '.env').read_text(encoding='utf-8-sig').splitlines():
        if '=' in line and not line.lstrip().startswith('#'):
            k, v = line.split('=', 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return {**env, **os.environ}


def ch(sql, env):
    port = env.get('CLICKHOUSE_HTTP_PORT', '8123')
    user = env.get('CLICKHOUSE_USER', 'default')
    password = env.get('CLICKHOUSE_PASSWORD', 'traffic_pass')
    database = env.get('CLICKHOUSE_DB', 'traffic_db')
    params = urllib.parse.urlencode({'database': database})
    auth = base64.b64encode(f'{user}:{password}'.encode()).decode()
    request = urllib.request.Request(f'http://127.0.0.1:{port}/?{params}',
        data=(sql + ' FORMAT JSONEachRow').encode(),
        headers={'Authorization': 'Basic ' + auth})
    with urllib.request.urlopen(request, timeout=30) as response:
        return [json.loads(line) for line in response.read().decode().splitlines() if line]


def wait_spark():
    # Her iki Kafka kaynağının başlangıç offset'i alınmış olmalı.
    for _ in range(60):
        r = compose('exec', '-T', 'spark', 'sh', '-c',
                    'test -f /tmp/spark-checkpoint-health/sources/0/0 && test -f /tmp/spark-checkpoint-metrics/sources/0/0',
                    check=False, capture=True)
        if r.returncode == 0:
            return
        time.sleep(2)
    compose('logs', '--tail', '30', 'spark', check=False)
    raise RuntimeError('Spark 120 saniyede hazir olmadi; deneye baslanmadi.')


def traffic_summary(directory, scenario, mode, seed, duration, expected_lanes):
    stats = list(directory.glob('*_istatistik.xml'))
    if len(stats) != 1:
        raise RuntimeError(f'Bir istatistik dosyasi bekleniyordu: {directory}')
    run_id = stats[0].name.removesuffix('_istatistik.xml')
    root = ET.parse(stats[0]).getroot()
    vehicles = root.find('vehicles')
    trips_stats = root.find('vehicleTripStatistics')
    trips = ET.parse(directory / f'{run_id}_yolculuk.xml').getroot().findall('tripinfo')
    completed = sum(float(trip.get('arrival', '-1')) >= 0 for trip in trips)
    co2 = sum(float(e.get('CO2_abs', '0')) for trip in trips for e in trip.findall('emissions')) / 1_000_000
    queues = defaultdict(int)
    raw_count = 0
    with (directory / f'{run_id}_trafik.jsonl').open(encoding='utf-8') as f:
        for line in f:
            row = json.loads(line)
            queues[row['simulasyon_zamani']] += row['kuyruk_uzunlugu']
            raw_count += 1
    if len(queues) != duration or raw_count != duration * expected_lanes:
        raise RuntimeError(f'Eksik yerel veri: {len(queues)}/{duration} adim, {raw_count} kayit.')
    return dict(deney_id=run_id, senaryo=scenario, algoritma=mode, seed=seed,
                simulasyon_suresi=duration, arac_sayisi=int(vehicles.get('inserted')),
                tamamlanan=completed, yolda_kalan=int(vehicles.get('running')),
                giris_bekleyen=int(vehicles.get('waiting')),
                ortalama_bekleme_sn=float(trips_stats.get('waitingTime')),
                ortalama_yolculuk_sn=float(trips_stats.get('duration')),
                ortalama_hiz_m_s=float(trips_stats.get('speed')),
                zaman_kaybi_sn=float(trips_stats.get('timeLoss')),
                ortalama_kuyruk=round(sum(queues.values()) / len(queues), 2),
                maksimum_kuyruk=max(queues.values()), toplam_co2_kg=round(co2, 2),
                toplam_durma_sayisi=sum(int(t.get('waitingCount', '0')) for t in trips),
                throughput_arac_saat=round(completed * 3600 / duration, 2))


def system_summary(run_id, duration, lanes, env):
    if not re.fullmatch(r'[A-Za-z0-9_-]+', run_id):
        raise ValueError('Gecersiz kosu kimligi')
    where = f"WHERE run_id='{run_id}'"
    # Son mikro-partilerin ClickHouse'a ulaşmasını bekle.
    expected_raw = duration * lanes
    for _ in range(40):
        health = ch('SELECT sum(records_in_batch) AS records, sum(malformed_records) AS bad, avgOrNull(records_per_sec) AS rate FROM stream_health ' + where, env)[0]
        if int(health['records']) >= expected_raw:
            break
        time.sleep(3)
    time.sleep(8)
    windows = ch('SELECT uniqExact(tuple(intersection_id,direction,window_end_sec)) AS observed, max(window_end_sec) AS last_window FROM windowed_metrics ' + where + f' AND window_end_sec <= {duration}', env)[0]
    events = ch('SELECT count() AS phase_events, countIf(end_to_end_latency_ms > 0) AS matched_events, if(countIf(end_to_end_latency_ms > 0) = 0, NULL, avgIf(end_to_end_latency_ms,end_to_end_latency_ms > 0)) AS mean_e2e_ms, if(countIf(end_to_end_latency_ms > 0) = 0, NULL, quantileExactIf(0.95)(end_to_end_latency_ms,end_to_end_latency_ms > 0)) AS p95_e2e_ms FROM applied_events ' + where, env)[0]
    commands = ch('SELECT uniqExact(decision_id) AS commands FROM control_commands ' + where, env)[0]
    expected_windows = (duration // 10) * lanes
    observed = int(windows['observed'])
    records = int(health['records'])
    raw_pct = 100 * records / expected_raw
    if records != expected_raw or not observed or (run_id.startswith('S') and '-adaptif_' in run_id and int(commands['commands']) == 0):
        raise RuntimeError(f'Akis dogrulamasi basarisiz: {run_id} raw={records}/{expected_raw}, windows={observed}, commands={commands["commands"]}')
    return dict(run_id=run_id, expected_raw_records=expected_raw, processed_records=records,
                raw_record_coverage_pct=round(raw_pct, 2), malformed_records=int(health['bad']),
                avg_records_per_sec=health['rate'], expected_windows=expected_windows,
                observed_windows=observed, window_continuity_pct=round(observed * 100 / expected_windows, 2),
                last_window_sec=windows['last_window'], commands=int(commands['commands']),
                phase_events=int(events['phase_events']), matched_events=int(events['matched_events']),
                mean_e2e_ms=events['mean_e2e_ms'], p95_e2e_ms=events['p95_e2e_ms'])


def save_csv(path, rows):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', newline='', encoding='utf-8-sig') as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys(), delimiter=';')
        w.writeheader()
        w.writerows(rows)
    tmp.replace(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--hizli', action='store_true', help='S1, adaptif, seed 42, 240 saniye')
    parser.add_argument('--batch', help='Yeni veya mevcut batch dizin adi (ayni ayarlarla devam)')
    args = parser.parse_args()
    env = env_file()
    delay = float(env.get('STEP_DELAY_SEC', '0.25'))
    lanes = int(env.get('EXPECTED_LANES', '29'))
    duration = 240 if args.hizli else 2400
    cases = [('S1','adaptif_koordineli',42)] if args.hizli else [
        (s,m,k) for s in ('S1','S2','S3') for k in (42,43,44)
        for m in ('sabit_koordineli','adaptif_koordineli')]
    name = args.batch or (('on-test-' if args.hizli else 'final-') + datetime.now().strftime('%Y%m%d-%H%M%S'))
    if not re.fullmatch(r'[A-Za-z0-9_-]+', name):
        raise ValueError('Batch adi yalnizca harf, rakam, tire ve alt cizgi icerebilir.')
    output = ROOT / 'results' / 'tmp' / 'docker_deneyleri' / name
    output.mkdir(parents=True, exist_ok=True)
    manifest = output / 'ayarlar.json'
    settings = dict(duration=duration, delay=delay, lanes=lanes, cases=[list(c) for c in cases])
    if manifest.exists() and json.loads(manifest.read_text()) != settings:
        raise RuntimeError('Batch ayarlari farkli; yeni batch adi kullanin.')
    manifest.write_text(json.dumps(settings, indent=2), encoding='utf-8')
    print(f'Kosu grubu: {output}', flush=True)
    # Eski ClickHouse/Grafana verileri ve imajlar korunur.
    compose('stop','simulation',check=False)
    compose('up','-d','kafka','kafka-init','clickhouse','clickhouse-writer','grafana')
    compose('build','simulation')
    traffic_rows, system_rows = [], []
    for i,(scenario, mode, seed) in enumerate(cases, 1):
        dest = output / f'{scenario}-{mode}-{seed}'
        done = dest / 'tamamlandi.json'
        if done.exists():
            result = json.loads(done.read_text(encoding='utf-8'))
            print(f'{i}/{len(cases)} Daha once tamamlandi: {dest.name}', flush=True)
        else:
            # Başarısız koşuların dosyaları korunur; tekrar ayrı dizinde yapılır.
            if dest.exists():
                dest = dest / datetime.now().strftime('tekrar-%Y%m%d-%H%M%S')
            dest.mkdir(parents=True, exist_ok=False)
            print(f'\n{i}/{len(cases)} {scenario} {mode} seed={seed}', flush=True)
            compose('up','-d','--no-deps','--force-recreate','spark','controller')
            wait_spark()
            compose('run','--rm','--no-deps','-T', '--volume',
                    str(dest.resolve())+':/app/simulation/sonuclar/denemeler',
                    '--entrypoint','python','simulation','/app/simulation/trafik_verisi.py',
                    scenario,str(duration),mode,'--kafka','--seed',str(seed),'--step-delay',str(delay))
            traffic = traffic_summary(dest, scenario, mode, seed, duration, lanes)
            system = system_summary(traffic['deney_id'], duration, lanes, env)
            result = dict(traffic=traffic,system=system)
            done.parent.mkdir(parents=True, exist_ok=True)
            done.write_text(json.dumps(result, indent=2), encoding='utf-8')
            print(f'Bitti: {traffic["deney_id"]}, akis: %{system["window_continuity_pct"]}', flush=True)
        traffic_rows.append(result['traffic'])
        system_rows.append(result['system'])
        save_csv(output/'trafik_sonuclari.csv', traffic_rows)
        save_csv(output/'sistem_sonuclari.csv', system_rows)
    print(f'\n{len(cases)} kosu tamamlandi: {output}', flush=True)

if __name__ == '__main__':
    main()
