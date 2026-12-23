"""18 deneyin CSV sonuçlarından ikinci Grafana panelini üretir; veritabanını değiştirmez."""
import argparse
import csv
import json
from pathlib import Path

METRICS = [
    ('wait', 'Ortalama bekleme süresi', 's', 'sn', True),
    ('queue', 'Ortalama kuyruk uzunluğu', 'none', 'araç', True),
    ('travel', 'Ortalama seyahat süresi', 's', 'sn', True),
    ('throughput', 'Araç geçiş kapasitesi', 'none', 'araç/saat', False),
    ('speed', 'Ortalama hız', 'velocityms', 'm/s', False),
    ('stops', 'Araç başına duruş', 'none', 'duruş/araç', True),
    ('co2', 'Toplam CO₂ emisyonu', 'none', 'kg', True),
    ('loss', 'Ortalama zaman kaybı', 's', 'sn', True),
    ('peak', 'Maksimum toplam kuyruk', 'none', 'araç', True),
]
DS = {'type': 'grafana-clickhouse-datasource', 'uid': 'clickhouse-traffic'}
SCENARIOS = ['S1', 'S2', 'S3']
MODES = {'sabit_koordineli': 'fixed', 'adaptif_koordineli': 'adaptive'}


def read_runs(path):
    runs = []
    with path.open(encoding='utf-8-sig', newline='') as f:
        for r in csv.DictReader(f, delimiter=';'):
            runs.append((r['senaryo'], MODES[r['algoritma']], int(r['seed']), int(r['simulasyon_suresi']),
                         float(r['ortalama_bekleme_sn']), float(r['ortalama_kuyruk']), float(r['ortalama_yolculuk_sn']),
                         float(r['throughput_arac_saat']), float(r['ortalama_hiz_m_s']),
                         int(r['toplam_durma_sayisi']) / int(r['arac_sayisi']), float(r['toplam_co2_kg']),
                         float(r['zaman_kaybi_sn']), float(r['maksimum_kuyruk'])))
    expected = {(s,m,k) for s in SCENARIOS for m in MODES.values() for k in (42,43,44)}
    if len(runs) != 18 or {r[:3] for r in runs} != expected or len({r[3] for r in runs}) != 1:
        raise ValueError('CSV tam ve eş koşullarda 18 deney içermelidir.')
    return runs


def make_dashboard(runs):
    # Kaynak CSV'nin denetlenebilir anlık kopyası: yeni tablo veya veri yazma işlemi yok.
    schema = 'scenario String, mode String, seed UInt32, duration UInt32, ' + ', '.join(f'{m[0]} Float64' for m in METRICS)
    rows = ', '.join('(' + ', '.join("'" + v + "'" if isinstance(v,str) else str(v) for v in r) + ')' for r in runs)
    source = f"values('{schema}', {rows})"
    where = 'WHERE scenario IN (${scenario:sqlstring}) AND seed IN (${seed:csv})'
    panels = []
    def add(kind, title, x, y, w, h, sql=None, description=''):
        p = {'id': len(panels)+1, 'type':kind, 'title':title, 'description':description, 'gridPos':{'x':x,'y':y,'w':w,'h':h}}
        if sql:
            p.update(datasource=DS, targets=[{'refId':'A','format':1,'queryType':'sql','rawSql':sql}])
        panels.append(p)
        return p
    def averages(key):
        return f"avgIf({key}, mode='fixed') AS f, avgIf({key}, mode='adaptive') AS a"
    def improvement(key, lower):
        return f"round(100 * ({'f-a' if lower else 'a-f'}) / nullIf(f,0), 2)"
    p=add('text','Deney tasarımı',0,0,24,4)
    p['options']={'mode':'markdown','content':'**Üsküdar · Nuhkuyusu Caddesi · 5 kavşak / 29 şerit**  \n18 yerel SUMO koşusu: 3 senaryo × 2 kontrol × 3 tohum (42–44), her koşu 2.400 simülasyon saniyesi.  \n**S1:** normal · **S2:** 600–1.200 sn talep artışı · **S3:** 600–1.200 sn şerit kapanması.  \nKaynak: `results/summary_18_runs.csv`. Bunlar yerel analiz deneyleridir; canlı Kafka/Docker koşusunun ölçümleri değildir.'}
    for i,(key,label,unit,display,lower) in enumerate(METRICS):
        sql=f"SELECT scenario AS Senaryo, round(f,2) AS `Sabit`, round(a,2) AS `Adaptif` FROM (SELECT scenario, {averages(key)} FROM {source} {where} GROUP BY scenario) ORDER BY Senaryo"
        p=add('barchart',f'{label} ({display})',(i%3)*8,4+(i//3)*8,8,8,sql,'Seçilen tohumların aritmetik ortalaması. '+('Düşük değer daha iyi.' if lower else 'Yüksek değer daha iyi.'))
        p['fieldConfig']={'defaults':{'unit':unit,'decimals':2,'min':0,'color':{'mode':'palette-classic'}},'overrides':[{'matcher':{'id':'byName','options':n},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':c}}]} for n,c in [('Sabit','#8FA4B9'),('Adaptif','#37B99A')]]}
        p['options']={'orientation':'horizontal','xField':'Senaryo','showValue':'always','stacking':'none','groupWidth':0.75,'barWidth':0.85,'legend':{'displayMode':'list','placement':'bottom','showLegend':True},'tooltip':{'mode':'multi','sort':'none'}}
    parts=[]
    for key,label,unit,display,lower in METRICS:
        parts.append(f"SELECT scenario AS Senaryo, '{label}' AS Metrik, '{display}' AS Birim, round(f,2) AS Sabit, round(a,2) AS Adaptif, {improvement(key,lower)} AS `İyileşme (%)`, round(sf,2) AS `Sabit SS`, round(sa,2) AS `Adaptif SS` FROM (SELECT scenario, {averages(key)}, stddevPopIf({key}, mode='fixed') AS sf, stddevPopIf({key}, mode='adaptive') AS sa FROM {source} {where} GROUP BY scenario)")
    sql='SELECT * FROM ('+' UNION ALL '.join(parts)+') ORDER BY Senaryo, Metrik'
    p=add('table','Karşılaştırma ve yüzde iyileşme',0,28,24,13,sql,'Pozitif iyileşme daha iyi, negatif daha kötü, sıfır değişim yok. SS: popülasyon standart sapması.')
    p['fieldConfig']={'defaults':{'decimals':2,'custom':{'align':'auto'}},'overrides':[{'matcher':{'id':'byName','options':'İyileşme (%)'},'properties':[{'id':'unit','value':'percent'},{'id':'custom.cellOptions','value':{'type':'color-text'}},{'id':'color','value':{'mode':'thresholds'}},{'id':'thresholds','value':{'mode':'absolute','steps':[{'color':'red','value':None},{'color':'gray','value':0},{'color':'green','value':0.00001}]}}]}]}
    p['options']={'showHeader':True,'cellHeight':'sm','footer':{'show':False}}
    sql=f"SELECT scenario AS Senaryo, if(mode='fixed','Sabit','Adaptif') AS `Yöntem`, seed AS Tohum, duration AS `Süre (sn)`, wait AS `Bekleme (sn)`, queue AS `Kuyruk (araç)`, travel AS `Seyahat (sn)`, throughput AS `Araç/saat`, speed AS `Hız (m/s)`, round(stops,2) AS Duruş, co2 AS `CO₂ (kg)`, loss AS `Zaman kaybı (sn)`, peak AS `Maks. kuyruk` FROM {source} {where} ORDER BY scenario,seed,mode DESC"
    add('table','Ham deney sonuçları (tohum bazında)',0,41,24,12,sql)
    def variable(name,label,values,query):
        return {'name':name,'label':label,'type':'custom','query':query,'multi':True,'includeAll':True,'current':{'text':['All'],'value':['$__all']},'options':[{'text':'All','value':'$__all','selected':True}]+[{'text':v,'value':v,'selected':False} for v in values]}
    return {'id':None,'uid':'grup41-deney-karsilastirma','title':'Grup 41 - Deneysel Performans Karşılaştırması','tags':['grup41','deney','performans'],'schemaVersion':39,'version':1,'editable':True,'refresh':'','time':{'from':'now-1h','to':'now'},'timezone':'browser','links':[],'templating':{'list':[variable('scenario','Senaryo',SCENARIOS,','.join(SCENARIOS)),variable('seed','Tohum',['42','43','44'],'42,43,44')]},'panels':panels}


def main():
    root=Path(__file__).resolve().parent.parent
    parser=argparse.ArgumentParser()
    parser.add_argument('--csv',type=Path,default=root/'results'/'summary_18_runs.csv')
    parser.add_argument('--output',type=Path,default=root/'grafana'/'dashboards'/'experiment_comparison.json')
    args=parser.parse_args()
    data=read_runs(args.csv)
    dashboard=make_dashboard(data)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(dashboard,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(f'{len(data)} kosu, {len(dashboard["panels"])} panel: {args.output}')

if __name__=='__main__':
    main()
