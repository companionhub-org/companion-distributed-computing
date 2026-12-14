"""Record a real operator-managed cluster trial. Does not assert physical separation."""
import argparse,json,os,platform,sys,time,statistics,datetime
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from verify import verify

def main():
    p=argparse.ArgumentParser();p.add_argument('--config',help='private coordinator admin.json');p.add_argument('--kind',choices=['stockout','primes','integral','montecarlo'],default='stockout');p.add_argument('--size',type=int,default=300000);p.add_argument('--chunk',type=int,default=10000);p.add_argument('--nodes',nargs='+',required=True);p.add_argument('--output',required=True);p.add_argument('--fault-node');p.add_argument('--label',required=True);p.add_argument('--timeout',type=float,default=900);a=p.parse_args()
    if a.config: os.environ.update(json.loads(Path(a.config).read_text()))
    c=Client(os.environ['DC_URL'],os.environ['DC_TOKEN']); path=Path(a.output); path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x') as f:
        def emit(d): f.write(json.dumps(dict(utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),**d))+'\n');f.flush()
        snapshot=c.call('/api/status'); nodes=[n for n in snapshot['nodes'] if n['online']]; ids={n['id'] for n in nodes}
        if ids!=set(a.nodes) or any(j['state']=='running' for j in snapshot['jobs']): raise RuntimeError('expected exactly listed online nodes and no active jobs')
        if a.fault_node and (a.fault_node not in ids or len(ids)<2): raise ValueError('fault test requires target and survivor')
        emit(dict(type='metadata',label=a.label,operator_reported_topology='see hardware manifest; not automatically verified',nodes=nodes,policy=snapshot['policy'],lease=snapshot['lease_seconds'],client_platform=platform.platform(),kind=a.kind,size=a.size,chunk=a.chunk))
        before=c.call('/api/metrics'); t=time.monotonic(); jid=c.call('/api/submit',dict(kind=a.kind,size=a.size,chunk=a.chunk))['job']; prompted=False; rtts=[]
        while True:
            x=time.monotonic(); s=c.call('/api/status?job='+jid); rtt=time.monotonic()-x; rtts.append(rtt); job=s['jobs'][0]; emit(dict(type='sample',elapsed=time.monotonic()-t,rtt=rtt,job=job,nodes=s['nodes'],events=s['events']))
            if a.fault_node and not prompted and any(n['id']==a.fault_node and n['active'] for n in s['nodes']):
                prompted=True;print('FAULT PROMPT: disconnect/stop',a.fault_node,'NOW; record actual UTC action time separately',flush=True);emit(dict(type='fault_prompt',node=a.fault_node))
            if job['state']!='running': break
            if time.monotonic()-t>a.timeout: raise TimeoutError('trial deadline; job may still be active')
            time.sleep(.15)
        elapsed=time.monotonic()-t; after=c.call('/api/metrics'); delta={k:{m:v-before.get(k,{}).get(m,0) for m,v in d.items()} for k,d in after.items()}; audit=c.call('/api/audit'); checked=verify(c,jid) if job['state']=='done' else {'ok':False}
        emit(dict(type='summary',elapsed=elapsed,status_rtt_median=statistics.median(rtts),job=job,audit=audit,verification=checked,route_counters=delta,fault_prompted=prompted)); print(json.dumps(dict(job=job,verified=checked['ok'],output=str(path)),indent=2)); return 0 if audit['ok'] and checked['ok'] and (not a.fault_node or (prompted and job['retries']>0)) else 1
if __name__=='__main__': raise SystemExit(main())
