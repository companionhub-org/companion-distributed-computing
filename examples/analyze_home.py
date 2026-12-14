"""Summarize physical/local JSONL. Reject failed rows, retain and disclose counts."""
import argparse,csv,json,statistics
from collections import defaultdict
from pathlib import Path

def main():
    p=argparse.ArgumentParser();p.add_argument('inputs',nargs='+');p.add_argument('--reference-label',required=True);p.add_argument('--out',required=True);a=p.parse_args();groups=defaultdict(list);failed=defaultdict(int)
    for path in a.inputs:
        rows=[json.loads(x) for x in Path(path).read_text().splitlines() if x.strip()];meta=next(r for r in rows if r['type']=='metadata');label=meta['label']
        for r in rows:
            if r['type'] not in ('trial','failure'):continue
            key=(label,r['kind'],r['size'],r['chunk'],r['execution'],r.get('slots',None));
            if r.get('ok'):groups[key].append(r)
            else:failed[key]+=1
    refs={}
    for key,rows in groups.items():
        l,k,n,c,m,s=key
        if l==a.reference_label and m=='serial':refs[k,n,c]=statistics.median(x['seconds'] for x in rows)
    out=[]
    for key in sorted(set(groups)|set(failed),key=str):
        l,k,n,c,m,s=key;rows=groups[key];times=[x['seconds'] for x in rows];med=statistics.median(times) if times else None;ref=refs.get((k,n,c));speed=ref/med if ref and med else None;q=statistics.quantiles(times,n=4,method='inclusive') if len(times)>1 else [None]*3
        def median(field):
            v=[r[field] for r in rows if r.get(field) is not None];return statistics.median(v) if v else None
        out.append(dict(label=l,kind=k,size=n,chunk=c,mode=m,slots=s,n=len(times),failed=failed[key],median_s=med,q1_s=q[0],q3_s=q[2],min_s=min(times) if times else None,max_s=max(times) if times else None,speedup_vs_reference_serial=speed,nominal_slot_efficiency=speed/s if speed and s else None,throughput_items_s=median('throughput_items_s'),accepted_task_cpu_s=median('task_cpu_seconds'),slot_cpu_fraction=median('slot_cpu_fraction'),worker_http_body_bytes=median('worker_http_body_bytes'),status_rtt_s=median('status_rtt_median_s')))
    path=Path(a.out);path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(out[0]));writer.writeheader();writer.writerows(out)
    print('Wrote',path,'; failed rows',sum(failed.values()),'; efficiency is nominal only on heterogeneous machines.')
if __name__=='__main__':main()
