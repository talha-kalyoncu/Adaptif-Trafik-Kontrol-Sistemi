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



def read_system(traffic_path, system_path):
    with traffic_path.open(encoding='utf-8-sig',newline='') as f:
        ids={r['deney_id']:(r['senaryo'],MODES[r['algoritma']],int(r['seed'])) for r in csv.DictReader(f,delimiter=';')}
    with system_path.open(encoding='utf-8-sig',newline='') as f:
        records=list(csv.DictReader(f,delimiter=';'))
    if len(records)!=18 or {r['run_id'] for r in records}!=set(ids):
        raise ValueError('Sistem ve trafik koşuları eşleşmiyor.')
    def optional(v):
        return float(v) if v else None
    return [(*ids[r['run_id']],int(r['processed_records']),int(r['malformed_records']),float(r['avg_records_per_sec']),float(r['raw_record_coverage_pct']),float(r['window_continuity_pct']),int(r['commands']),int(r['matched_events']),optional(r['mean_e2e_ms']),optional(r['p95_e2e_ms'])) for r in records]

def make_dashboard(runs, system_runs=None, local_runs=None):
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
    p['options']={'mode':'markdown','content':'**Üsküdar · Nuhkuyusu Caddesi · 5 kavşak / 29 şerit**  \n18 Docker–Kafka–Spark–SUMO koşusu: 3 senaryo × 2 kontrol × 3 tohum (42–44), her koşu 2.400 simülasyon saniyesi.  \n**S1:** normal · **S2:** 600–1.200 sn talep artışı · **S3:** 600–1.200 sn şerit kapanması.  \nKaynak: `results/summary_18_runs_docker.csv` ve `results/system_metrics_18_runs_docker.csv`. Sabit ve adaptif testler aynı ağda, aynı talep ve başlangıç koşullarıyla yapılmıştır.'}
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
    sql=f"SELECT scenario AS Senaryo, if(mode='fixed','Sabit','Adaptif') AS `Yöntem`, seed AS Tohum, duration AS `Süre (sn)`, wait AS `Bekleme (sn)`, queue AS `Kuyruk (araç)`, travel AS `Seyahat (sn)`, throughput AS `Araç/saat`, speed AS `Hız (m/s)`, round(stops,2) AS `Duruş`, co2 AS `CO₂ (kg)`, loss AS `Zaman kaybı (sn)`, peak AS `Maks. kuyruk` FROM {source} {where} ORDER BY scenario,seed,mode DESC"
    add('table','Ham deney sonuçları (tohum bazında)',0,41,24,12,sql)

    if system_runs is not None:
        system_schema = "scenario String, mode String, seed UInt32, records UInt64, bad UInt64, rate Float64, coverage Float64, continuity Float64, commands UInt64, applied UInt64, mean_ms Nullable(Float64), p95_ms Nullable(Float64)"
        def literal(v):
            if v is None:
                return "NULL"
            return "'" + v + "'" if isinstance(v, str) else str(v)
        values = ', '.join('(' + ', '.join(literal(v) for v in r) + ')' for r in system_runs)
        sys_source = f"values('{system_schema}', {values})"
        p = add('text', 'Sistem performansı', 0, 53, 24, 3)
        p['options'] = {'mode':'markdown','content':'**Kafka / Spark / ClickHouse ölçümleri** — 10 sn pencere, 29 giriş şeridi. Son pencere watermark nedeniyle kapanmaz; ham kayıt kapsaması ayrı gösterilir. Sabit kontrolde uygulanan adaptif karar olmadığı için E2E gecikme ölçülmez.'}
        for j,(key,label,unit) in enumerate([('rate','İşlenen kayıt/saniye','none'),('continuity','Pencere sürekliliği','percent'),('coverage','Ham kayıt kapsaması','percent')]):
            q=f"SELECT scenario AS Senaryo, round(avgIf({key}, mode='fixed'),2) AS Sabit, round(avgIf({key}, mode='adaptive'),2) AS Adaptif FROM {sys_source} {where} GROUP BY scenario ORDER BY scenario"
            p=add('barchart',label,j*8,56,8,8,q,'Her senaryonun seçili koşularındaki ortalama.')
            p['fieldConfig']={'defaults':{'unit':unit,'decimals':2,'min':0},'overrides':[{'matcher':{'id':'byName','options':n},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':c}}]} for n,c in [('Sabit','#8FA4B9'),('Adaptif','#37B99A')]]}
            if unit=='percent': p['fieldConfig']['defaults']['max']=100
            p['options']={'orientation':'horizontal','xField':'Senaryo','showValue':'always','stacking':'none','legend':{'displayMode':'list','placement':'bottom','showLegend':True},'tooltip':{'mode':'multi'}}
        q=f"SELECT scenario AS Senaryo, round(avg(mean_ms)/1000,2) AS `Ortalama`, round(avg(p95_ms)/1000,2) AS `Ortalama P95` FROM {sys_source} {where} AND mode='adaptive' GROUP BY scenario ORDER BY scenario"
        p=add('barchart','Uçtan uca gecikme — yalnız adaptif (sn)',0,64,12,9,q,'Güvenli faz geçişi dahil. P95, seçilen koşuların P95 değerlerinin aritmetik ortalamasıdır; birleşik P95 değildir.')
        p['fieldConfig']={'defaults':{'unit':'s','min':0,'decimals':2},'overrides':[{'matcher':{'id':'byName','options':n},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':c}}]} for n,c in [('Ortalama','#37B99A'),('Ortalama P95','#E5A54B')]]}
        p['options']={'orientation':'horizontal','xField':'Senaryo','showValue':'always','stacking':'none','legend':{'displayMode':'list','placement':'bottom','showLegend':True}}
        q=f"SELECT scenario AS Senaryo, sumIf(commands,mode='adaptive') AS `Üretilen karar`, sumIf(applied,mode='adaptive') AS `Uygulanan değişiklik olayı` FROM {sys_source} {where} GROUP BY scenario ORDER BY scenario"
        p=add('barchart','Karar ve uygulama olayları — adaptif',12,64,12,9,q,'Bir karar birden çok kavşakta uygulanabilir; yalnızca gerçekten değişen süreler/planlar eşleştirilmiştir. Her komutun uygulanması zorunlu değildir.')
        p['fieldConfig']={'defaults':{'unit':'none','min':0,'decimals':0},'overrides':[{'matcher':{'id':'byName','options':n},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':c}}]} for n,c in [('Üretilen karar','#8FA4B9'),('Uygulanan değişiklik olayı','#37B99A')]]}
        p['options']={'orientation':'horizontal','xField':'Senaryo','showValue':'always','stacking':'none','legend':{'displayMode':'list','placement':'bottom','showLegend':True}}
        q=f"SELECT scenario AS Senaryo, if(mode='fixed','Sabit','Adaptif') AS `Yöntem`, seed AS Tohum, records AS `İşlenen kayıt`, bad AS `Hatalı kayıt`, round(rate,2) AS `Kayıt/sn`, coverage AS `Ham kapsama (%)`, continuity AS `Pencere (%)`, commands AS Karar, applied AS `Değişiklik olayı`, round(mean_ms/1000,2) AS `Ort. gecikme (sn)`, round(p95_ms/1000,2) AS `P95 (sn)` FROM {sys_source} {where} ORDER BY scenario,seed,mode DESC"
        p=add('table','18 koşunun sistem ölçümleri',0,73,24,12,q,'Boş gecikme değeri uygulanmış adaptif karar yok anlamına gelir.')
        p['fieldConfig']={'defaults':{'custom':{'align':'auto'},'noValue':'—'}}


    if local_runs is not None:
        combined = [("local", *r) for r in local_runs] + [("docker", *r) for r in runs]
        combined_schema = 'environment String, ' + schema
        combined_rows = ', '.join('(' + ', '.join("'" + v + "'" if isinstance(v,str) else str(v) for v in r) + ')' for r in combined)
        combined_source = f"values('{combined_schema}', {combined_rows})"
        p=add('text','Yerel deneyden bütünleşik sisteme',0,85,24,4)
        p['options']={'mode':'markdown','content':'Yerel 18 koşu algoritmayı değerlendirmek için, Docker üzerindeki 18 koşu ise Kafka–Spark–SUMO bütünleşik sistemini değerlendirmek için yapıldı. Nihai Docker sonuçlarında adaptif kontrol üç senaryoda da bekleme süresini, ortalama kuyruğu ve CO₂ emisyonunu azaltmıştır. Yerel ve Docker sonuçlarının farklı olması, kontrol ve veri işleme koşulları farklı olduğu için beklenebilir; bu etkenlerin payı ayrı ölçülmemiştir.'}
        for j,(key,label,unit) in enumerate([('wait','Bekleme süresi azalması','sn'),('queue','Ortalama kuyruk azalması','araç'),('co2','CO₂ emisyonu azalması','kg')]):
            q=f"SELECT scenario AS Senaryo, round(avgIf(improvement,environment='local'),2) AS Yerel, round(avgIf(improvement,environment='docker'),2) AS Docker FROM (SELECT scenario,environment,100*(avgIf({key},mode='fixed')-avgIf({key},mode='adaptive'))/nullIf(avgIf({key},mode='fixed'),0) AS improvement FROM {combined_source} {where} GROUP BY scenario,environment) GROUP BY scenario ORDER BY scenario"
            p=add('barchart',label+' (%)',j*8,89,8,8,q,'Her çalışma ortamında kendi sabit kontrolüne göre yüzde iyileşme. Negatif değer kötüleşmedir.')
            p['fieldConfig']={'defaults':{'unit':'percent','decimals':2},'overrides':[{'matcher':{'id':'byName','options':n},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':c}}]} for n,c in [('Yerel','#8FA4B9'),('Docker','#37B99A')]]}
            p['options']={'orientation':'horizontal','xField':'Senaryo','showValue':'always','stacking':'none','legend':{'displayMode':'list','placement':'bottom','showLegend':True},'tooltip':{'mode':'multi'}}
        parts=[]
        for key,label,unit,display,lower in METRICS:
            f0=f"avgIf({key},environment='local' AND mode='fixed')"
            a0=f"avgIf({key},environment='local' AND mode='adaptive')"
            f1=f"avgIf({key},environment='docker' AND mode='fixed')"
            a1=f"avgIf({key},environment='docker' AND mode='adaptive')"
            sign=1 if lower else -1
            parts.append(f"SELECT scenario AS Senaryo, '{label}' AS Metrik, '{display}' AS Birim, round({a0},2) AS `Yerel adaptif`, round({a1},2) AS `Docker adaptif`, round({sign}*100*({f0}-{a0})/nullIf({f0},0),2) AS `Yerel iyileşme (%)`, round({sign}*100*({f1}-{a1})/nullIf({f1},0),2) AS `Docker iyileşme (%)` FROM {combined_source} {where} GROUP BY scenario")
        p=add('table','Yerel ve Docker sonuçları',0,97,24,12,'SELECT * FROM ('+' UNION ALL '.join(parts)+') ORDER BY Senaryo, Metrik')
        p['fieldConfig']={'defaults':{'decimals':2,'custom':{'align':'auto'}}}

    def variable(name,label,values,query):
        return {'name':name,'label':label,'type':'custom','query':query,'multi':True,'includeAll':True,'current':{'text':['All'],'value':['$__all']},'options':[{'text':'All','value':'$__all','selected':True}]+[{'text':v,'value':v,'selected':False} for v in values]}
    return {'id':None,'uid':'grup41-deney-karsilastirma','title':'Grup 41 - Deneysel Performans Karşılaştırması','tags':['grup41','deney','performans'],'schemaVersion':39,'version':4,'editable':True,'refresh':'','time':{'from':'now-1h','to':'now'},'timezone':'browser','links':[],'templating':{'list':[variable('scenario','Senaryo',SCENARIOS,','.join(SCENARIOS)),variable('seed','Tohum',['42','43','44'],'42,43,44')]},'panels':panels}


def main():
    root=Path(__file__).resolve().parent.parent
    parser=argparse.ArgumentParser()
    parser.add_argument('--csv',type=Path,default=root/'results'/'summary_18_runs_docker.csv')
    parser.add_argument('--system',type=Path,default=root/'results'/'system_metrics_18_runs_docker.csv')
    parser.add_argument('--local',type=Path,default=root/'results'/'summary_18_runs.csv')
    parser.add_argument('--output',type=Path,default=root/'grafana'/'dashboards'/'experiment_comparison.json')
    args=parser.parse_args()
    data=read_runs(args.csv)
    system_data=read_system(args.csv,args.system)
    dashboard=make_dashboard(data,system_data,read_runs(args.local))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(dashboard,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(f'{len(data)} kosu, {len(dashboard["panels"])} panel: {args.output}')

if __name__=='__main__':
    main()
