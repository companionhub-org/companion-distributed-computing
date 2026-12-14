"""Registered research scenarios with full scalar verification and reproducible output."""
import argparse,json,sys,time,uuid,math
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.compute import KERNELS,partition
from distributed.__main__ import wait
from home_bench import client_from,online,get_rows
from verify import verify

def run(c,size,chunk):
    scenarios=('stockout','stockout_mid','stockout_buffer','diffusion','diffusion_strict','diffusion_seeded')
    for k in scenarios:
        partition(k,size,chunk)
        if not any(k in n['kernels'] for n in online(c)):raise RuntimeError('No eligible online worker: '+k)
    out={}
    for k in scenarios:
        j=c.call('/api/submit',dict(kind=k,size=size,chunk=chunk,request_id=uuid.uuid4().hex))['job'];job=wait(c,j,timeout=1800)
        t=time.perf_counter();v=verify(c,j);verify_s=time.perf_counter()-t
        if not v['ok']:raise RuntimeError('Verification failed: '+j)
        rows=get_rows(c,j);by_node={}
        for r in rows:
            d=by_node.setdefault(r['worker'],dict(parts=0,items=0,cpu_s=0));d['parts']+=1;d['items']+=r['work_items'];d['cpu_s']+=r['cpu_seconds'] or 0
        out[k]=dict(job=job,verification=v,verification_wall_s=verify_s,by_node=by_node,task_rows=rows)
    v={k:x['job']['result'] for k,x in out.items()};assert v['stockout']>=v['stockout_mid']>=v['stockout_buffer'] and v['diffusion_seeded']>=v['diffusion']>=v['diffusion_strict']
    feasible=[cap for cap,k in [(300,'stockout'),(315,'stockout_mid'),(330,'stockout_buffer')] if v[k]<=.10]
    return dict(size_per_scenario=size,chunk=chunk,scenarios=out,lowest_tested_capacity_at_risk_at_most_10pct=min(feasible) if feasible else None,threshold_effect=v['diffusion']-v['diffusion_strict'],seed_effect=v['diffusion_seeded']-v['diffusion'],limitations='Synthetic deterministic models; common trial indices, not empirical data. Only three discrete capacities and ring graph; no population inference or real inventory advice. Full scalar reference verification outside compute time.')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--size',type=int,default=50000);p.add_argument('--chunk',type=int,default=10000);p.add_argument('--out',required=True);a=p.parse_args()
    with Path(a.out).open('x') as f:json.dump(run(client_from(a.config),a.size,a.chunk),f,indent=2)
