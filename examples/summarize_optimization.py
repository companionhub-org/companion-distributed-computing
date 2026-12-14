"""Summarize raw benchmark profiles; optional PNGs, no data rewriting."""
import argparse,csv,json,statistics as st
from collections import defaultdict
from pathlib import Path
PROFILES=('comparison','transport','scale','research','coarse','chunks')

def summarize(source):
    grouped=defaultdict(list);counts={}
    for name in PROFILES:
        path=source/(name+'.jsonl')
        if not path.exists():continue
        raw=[json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        counts[name]={k:sum(x['type']==k for x in raw) for k in ('trial','warmup','failure')}
        for x in raw:
            if x['type']=='trial':grouped[name,x['kind'],x['size'],x['chunk'],x['mode'],x['slots']].append(x)
    rows=[]
    metrics=('server_seconds','worker_requests','worker_http_body_bytes','tasks','slot_cpu_fraction','task_cpu_seconds','throughput_items_s','status_rtt_median_s','task_service_median_s')
    for (profile,kind,size,chunk,mode,slots),xs in sorted(grouped.items()):
        t=[x['seconds'] for x in xs];r=dict(profile=profile,kind=kind,size=size,chunk=chunk,mode=mode,slots=slots,n=len(t),ok=sum(bool(x['ok']) for x in xs),median_s=st.median(t),min_s=min(t),max_s=max(t),mean_s=st.mean(t),cv=st.pstdev(t)/st.mean(t),result=xs[0]['result'])
        for m in metrics:
            vals=[x[m] for x in xs if x.get(m) is not None];r['median_'+m]=st.median(vals) if vals else None
        rows.append(r)
    for r in rows:
        same=[x for x in rows if all(x[k]==r[k] for k in ('profile','kind','size','chunk'))]
        for label,pred in [('serial',lambda x:x['mode']=='serial'),('pool',lambda x:x['mode']=='pool'),('old_fixed',lambda x:x['mode']=='old-fixed'),('cluster1',lambda x:x['mode']=='new-fixed' and x['slots']==1)]:
            base=next((x for x in same if pred(x)),None);r['speedup_vs_'+label]=base['median_s']/r['median_s'] if base else None
        r['parallel_efficiency_vs_serial']=r['speedup_vs_serial']/r['slots'] if r['speedup_vs_serial'] is not None else None
    return rows,counts

def figures(rows,out):
    try:
        import matplotlib;matplotlib.use('Agg');import matplotlib.pyplot as plt
    except ImportError:return
    def bar(title,selected,filename,labels):
        if not selected:return
        fig,ax=plt.subplots(figsize=(9,4.5));ys=[x['median_s'] for x in selected];err=[[x['median_s']-x['min_s'] for x in selected],[x['max_s']-x['median_s'] for x in selected]]
        ax.bar(labels,ys,yerr=err,capsize=4);ax.set_ylabel('Seconds (median, min–max)');ax.set_title(title);ax.tick_params(axis='x',rotation=24);fig.tight_layout();fig.savefig(out/filename,dpi=150);plt.close(fig)
    modes=['serial','pool','old-fixed','old-adaptive','new-fixed','new-guided']
    for kind,size,chunk in [('integral',100000,1000),('stockout',100000,5000),('stockout',200000,50000)]:
        sel=sorted([x for x in rows if x['profile']=='comparison' and x['kind']==kind and x['size']==size],key=lambda x:modes.index(x['mode']));bar(f'{kind}: {size:,} items, chunk {chunk:,} (one host)',sel,f'{kind}-{size}-comparison.png',[x['mode'] for x in sel])
    sel=sorted([x for x in rows if x['profile']=='scale' and x['kind']=='stockout'],key=lambda x:x['slots']);bar('Stockout: 200,000 periods, local slot scaling',sel,'stockout-scaling.png',[str(x['slots'])+' slots' for x in sel])
    sel=sorted([x for x in rows if x['profile']=='coarse'],key=lambda x:modes.index(x['mode']));bar('Stockout: 400,000 periods, coarse scheduler comparison',sel,'scheduler-coarse.png',[x['mode'] for x in sel])
    sel=sorted([x for x in rows if x['profile']=='chunks' and x['mode']=='new-fixed'],key=lambda x:x['chunk']);bar('Stockout: 200,000 periods, chunk-size sensitivity',sel,'chunk-size.png',[f'{x["chunk"]:,}' for x in sel])

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('source',type=Path);p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True);rows,counts=summarize(a.source);assert rows
    with (a.out/'summary.csv').open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
    (a.out/'summary.json').write_text(json.dumps(dict(counts=counts,groups=rows),indent=2)+'\n');figures(rows,a.out);print(json.dumps(counts))
