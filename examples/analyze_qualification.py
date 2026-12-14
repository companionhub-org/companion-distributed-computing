"""Derive CSV/JSON and plots from the saved raw JSONL; matplotlib optional."""
import argparse,csv,json,statistics as st
from pathlib import Path

def main():
    p=argparse.ArgumentParser();p.add_argument('input');p.add_argument('--out',required=True);a=p.parse_args();out=Path(a.out);out.mkdir(parents=True,exist_ok=True)
    rows=[json.loads(x) for x in Path(a.input).read_text().splitlines()]; trials=[r for r in rows if r['type']=='trial']; groups={}
    for r in trials:groups.setdefault((r['kind'],r['size'],r['chunk'],r['mode'],r['slots']),[]).append(r)
    summaries=[]
    for (k,n,c,m,s),rs in sorted(groups.items()):
        xs=[r['seconds'] for r in rs]; med=st.median(xs); ref=st.median(r['seconds'] for r in groups[k,n,c,'serial',0]); d=dict(kind=k,size=n,chunk=c,mode=m,slots=s,n=len(xs),median_seconds=med,min_seconds=min(xs),max_seconds=max(xs),sample_stdev=st.stdev(xs) if len(xs)>1 else None,speedup=ref/med,slot_efficiency=ref/med/max(1,s),throughput_items_per_second=n/med,median_task_cpu_fraction=st.median(r['slot_cpu_fraction'] for r in rs))
        if m=='http':
            pool=st.median(r['seconds'] for r in groups[k,n,c,'pool',s]);d.update(median_worker_body_bytes=st.median(r['worker_body_bytes'] for r in rs),median_status_rtt_ms=1000*st.median(r['status_rtt_median_seconds'] for r in rs),median_task_service_seconds=st.median(r['task_service_median_seconds'] for r in rs),http_minus_pool_seconds=med-pool,median_setup_seconds=st.median(r['setup_seconds'] for r in rs))
        summaries.append(d)
    (out/'summary.json').write_text(json.dumps(summaries,indent=2)+'\n'); fields=list(dict.fromkeys(k for d in summaries for k in d))
    with (out/'summary.csv').open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(summaries)
    try:import matplotlib;matplotlib.use('Agg');import matplotlib.pyplot as plt
    except ImportError:print('matplotlib absent; CSV and JSON produced');return
    cases=sorted({(r['kind'],r['size'],r['chunk']) for r in summaries})
    for k,n,c in cases:
        ds=sorted([r for r in summaries if (r['kind'],r['size'],r['chunk'])==(k,n,c)],key=lambda d: (['serial','pool','http'].index(d['mode']),d['slots']))
        labels=[d['mode']+(' '+str(d['slots']) if d['slots'] else '') for d in ds]; vals=[d['median_seconds'] for d in ds]; fig,ax=plt.subplots(figsize=(8,4.5));ax.bar(labels,vals,yerr=[[v-d['min_seconds'] for v,d in zip(vals,ds)],[d['max_seconds']-v for v,d in zip(vals,ds)]],capsize=4);ax.set_ylabel('Wall time (s; lower is better)');ax.set_title(f'{k}: N={n:,}, chunk={c:,}\nSingle host; median and min–max');ax.grid(axis='y',alpha=.2);fig.tight_layout();fig.savefig(out/f'{k}-{n}-{c}-timing.png',dpi=160);plt.close(fig)
if __name__=='__main__':main()
