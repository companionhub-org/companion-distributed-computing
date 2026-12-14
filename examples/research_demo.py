"""Run paired allowlisted scenarios on an existing private cluster; verify every part."""
import argparse,json,sys,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from home_bench import client_from,online
from distributed.__main__ import wait
from distributed.compute import partition, LEGACY_KERNELS
from verify import verify

def run(c,size,chunk):
    out={}
    kinds=('stockout','stockout_buffer','diffusion','diffusion_strict')
    nodes=online(c)
    for k in kinds:
        partition(k,size,chunk)
        if not any(k in n.get('kernels',LEGACY_KERNELS) for n in nodes):raise RuntimeError('No online worker supports '+k)
    for k in kinds:
        jid=c.call('/api/submit',dict(kind=k,size=size,chunk=chunk,request_id=uuid.uuid4().hex))['job'];j=wait(c,jid,timeout=1800);v=verify(c,jid)
        if not v['ok']:raise RuntimeError('verification failed')
        out[k]=dict(result=j['result'],job=jid,elapsed_s=j['elapsed_seconds'],retries=j['retries'],parts=j['counts']['done'],verified=True)
    return dict(size_per_scenario=size,results=out,stockout_risk_reduction=out['stockout']['result']-out['stockout_buffer']['result'],adoption_reduction=out['diffusion']['result']-out['diffusion_strict']['result'],note='Synthetic illustrative deterministic models, common trial indices; not empirical social or inventory predictions.')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--size',type=int,default=50000);p.add_argument('--chunk',type=int,default=5000);p.add_argument('--out',required=True);a=p.parse_args();c=client_from(a.config)
    if not online(c):p.error('join a worker first')
    with Path(a.out).open('x') as f:json.dump(run(c,a.size,a.chunk),f,indent=2)
