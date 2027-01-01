"""Validate archived numerical evidence without Spark; not a rerun."""
from pathlib import Path
import json, statistics, collections
E=Path(__file__).resolve().parents[1]/"evidence"
def read(p):return json.loads((E/p).read_text())
def require(ok,message):
    if not ok:raise ValueError(message)
out={}
for name,sub,n in [('standard','01_standard/benchmark',27),('large','02_large/benchmark',9),('enterprise','03_enterprise/enterprise',90),('pilot','03_enterprise/pilot',5),('hive_pilot','03_enterprise/hive',5)]:
    rows=read(sub+'/trials.json')
    require(len(rows)==n and all(x['expected_outcome'] for x in rows),name)
    methods=collections.defaultdict(list)
    for row in rows:methods[row['method']].append(row)
    for method,rs in methods.items():
        require(all(r['oracle_match']==(method!='native_restore') for r in rs),name+' '+method)
    out[name]={'trials':len(rows),'methods':{m:{'oracle_matches':sum(r['oracle_match'] for r in rs),'trials':len(rs),'median_recovery_s':statistics.median(r['recovery_seconds'] for r in rs)} for m,rs in methods.items()}}
for group,n in [('safety',5),('profiling',24)]:
    a=read('04_advanced/'+group+'/trials.json')
    require(len(a)==n and all(r['passed'] for r in a),group)
    out[group]={'trials':n,'passed':n}
for name,paths in [('embedded_airflow',['05_embedded_airflow/summary.json']),('external_hive',['06_external_hive/summary.json','07_external_hive_repeats/repetition_1/summary.json','07_external_hive_repeats/repetition_2/summary.json'])]:
    runs=[]
    for p in paths:
        j=read(p);require(j['status']=='PASS',p)
        for x in j['runs']:
            r=x['result'];require(x['dag_state']=='success' and len(x['task_states'])==15 and all(v=='success' for v in x['task_states'].values()),p)
            require(r['total_rows']==600006 and len(r['oracle'])==6 and all(v['match'] and v['missing']==0 and v['unexpected']==0 for v in r['oracle'].values()),p)
            require(all(r['checks'].values()),p)
            runs.append(r['recovery_seconds'])
    out[name]={'runs':len(runs),'recovery_s':runs,'oracle_rows_per_run':600006}
p=read('08_plan_bound_synthetic/evidence/scenario_results.json')['scenarios']
require(len(p)==4 and all(x['result']=='PASS' and all(x['checks'].values()) for x in p),'synthetic')
out['plan_bound_synthetic']={'cases':len(p),'checks':sum(len(x['checks']) for x in p)}
rs=[]
for i in range(1,4):
    r=read(f'09_plan_bound_taxi/evidence/trial_{i}/scenario.json')
    require(r['seed']==20270110+i and r['total_rows_expected']==600006 and r['result']=='PASS' and all(r['checks'].values()),f'taxi {i}')
    ids=set(r['fault_ids']);require(len(ids)==100 and len(r['cdf_footprint'])==6,f'taxi {i} scope')
    for t,v in r['cdf_footprint'].items():
        require(v['version_increment']==1 and len(v['preimage_ids'])==len(v['postimage_ids'])==100 and set(v['preimage_ids'])==set(v['postimage_ids'])==ids and not v['other_types'],f'taxi {i} {t}')
    require(len(r['final_oracle'])==6 and all(v['match'] and v['missing']==0 and v['unexpected']==0 for v in r['final_oracle'].values()),f'taxi {i} oracle')
    rs.append(r)
times=[r['recovery_seconds'] for r in rs]
out['plan_bound_taxi']={'runs':3,'checks':sum(len(r['checks']) for r in rs),'recovery_s':times,'mean_s':statistics.mean(times),'sample_sd_s':statistics.stdev(times),'rows_per_run':600006}
hashes=[read(p)['sha256'] for p in ['05_embedded_airflow/source_manifest.json','06_external_hive/source_manifest.json','07_external_hive_repeats/repetition_1/source_manifest.json','07_external_hive_repeats/repetition_2/source_manifest.json','09_plan_bound_taxi/evidence/source_manifest.json']]
require(len(set(hashes))==1 and hashes[0]=='c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510','source digest')
out['taxi_sha256']=hashes[0]
print(json.dumps(out,indent=2))
