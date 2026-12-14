"""Reproducible single-host comparison: exact v0.4.1 checkout vs v0.4.2.
Pass --baseline pointing at the physical qualification source tree. No physical claims.
"""
import argparse, concurrent.futures as cf, contextlib, functools, json, math, multiprocessing as mp, os, random, socket, statistics, subprocess, sys, tempfile, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from distributed.compute import execute_reference as execute, aggregate, partition
from home_bench import hardware, local, get_rows, delta_metrics
from benchmark import stop, until
ROOT=Path(__file__).resolve().parents[1]
CASES=[('integral',100000,1000),('stockout',100000,5000),('stockout',200000,50000)]
MODES=['serial','pool','old-fixed','old-adaptive','new-fixed','new-guided']
@functools.lru_cache(maxsize=30000)
def expected(k,a,b,n):return execute(k,dict(start=a,end=b,size=n))

def check(k,n,rows,result):
    pos=0; vals=[]
    for r in sorted(rows,key=lambda x:x['args']['start']):
        a=r['args']; v=expected(k,a['start'],a['end'],n);vals.append(v)
        assert a['start']==pos and a['size']==n and r['state']=='done'
        assert math.isclose(v,r['result'],rel_tol=1e-12,abs_tol=1e-12) if k=='integral' else v==r['result']
        pos=a['end']
    assert pos==n and math.isclose(aggregate(k,n,vals),result,rel_tol=1e-12,abs_tol=1e-12)

@contextlib.contextmanager
def cluster(root,policy,slots,log,*,legacy=False,backend="scalar"):
    with tempfile.TemporaryDirectory() as td:
        with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        url=f'http://127.0.0.1:{port}';env={k:v for k,v in os.environ.items() if not k.startswith('DC_') and k!='PYTHONPATH'};env['DC_URL']=url;env['DC_NUMERIC_BACKEND']=backend
        c=Client(url);ps=[]
        def start(*args):
            p=subprocess.Popen([sys.executable,'-m','distributed',*args],cwd=root,env=env,stdout=log,stderr=log,start_new_session=os.name=='posix');ps.append(p);return p
        try:
            start('server','--port',str(port),'--db',str(Path(td)/'db'),'--policy',policy,'--lease','8');until(lambda:c.call('/api/status'))
            # One worker per two slots (last one may have one); no physical separation.
            for i in range(0,slots,2):start('worker','--name',f'w{i//2}','--node-id',f'w{i//2}','--slots',str(min(2,slots-i)),*(['--legacy-transport'] if legacy else []))
            until(lambda:sum(n['slots'] for n in c.call('/api/status')['nodes'] if n['online'])==slots)
            yield c
        finally:
            for p in reversed(ps):stop(p)

def run_remote(c,k,n,ch,slots):
    before=c.call('/api/metrics');t=time.perf_counter();jid=c.call('/api/submit',dict(kind=k,size=n,chunk=ch))['job'];rtts=[]
    while True:
        t0=time.perf_counter();j=c.call('/api/status?job='+jid)['jobs'][0];rtts.append(time.perf_counter()-t0)
        if j['state']!='running':break
        if time.perf_counter()-t>180:raise TimeoutError(jid)
        time.sleep(.025)
    elapsed=time.perf_counter()-t;after=c.call('/api/metrics');rows=get_rows(c,jid);d=delta_metrics(before,after)
    assert j['state']=='done' and j['retries']==0 and c.call('/api/audit')['ok'];check(k,n,rows,j['result'])
    routes=('/api/claim','/api/complete','/api/exchange','/api/register','/api/heartbeat');cpu=sum(x['cpu_seconds'] or 0 for x in rows);per_node={}
    for row in rows:
        a=per_node.setdefault(row['worker'],dict(tasks=0,items=0,cpu_seconds=0));a['tasks']+=1;a['items']+=row['work_items'];a['cpu_seconds']+=row['cpu_seconds'] or 0
    return dict(ok=True,seconds=elapsed,server_seconds=j['elapsed_seconds'],result=j['result'],slots=slots,tasks=len(rows),throughput_items_s=n/elapsed,task_cpu_seconds=cpu,slot_cpu_fraction=cpu/(elapsed*slots),worker_requests=sum(d.get(r,{}).get('requests',0) for r in routes),worker_http_body_bytes=sum(d.get(r,{}).get(m,0) for r in routes for m in ('request_body_bytes','response_body_bytes')),status_rtt_median_s=statistics.median(rtts),task_service_median_s=statistics.median(x['completed_at']-x['started'] for x in rows),route_counters=d,per_node=per_node,task_rows=rows,retries=j['retries'])

def main():
    p=argparse.ArgumentParser(description='v0.5.0 same-host reproducible benchmark');p.add_argument('--baseline',required=True);p.add_argument('--out',required=True);p.add_argument('--repeats',type=int,default=3);p.add_argument('--profile',choices=['main','scale'],default='main');a=p.parse_args();baseline=Path(a.baseline).resolve();out=Path(a.out);out.parent.mkdir(parents=True,exist_ok=True)
    if a.profile=='main':
        plan=[(('stockout',300000,25000),m,2) for m in ('old-fixed','new-fixed','new-guided','serial','pool','vector-serial','vector-pool','vector-fixed')]+[(('integral',100000,1000),m,2) for m in ('old-fixed','new-fixed','new-guided','serial','pool')]
    else:
        plan=[(('stockout',2000000,100000),m,s) for m,s in [('vector-serial',1),('vector-pool',2),('vector-pool',4),('vector-fixed',1),('vector-fixed',2),('vector-fixed',4),('vector-guided',4)]]
    rng=random.Random(8731);rng.shuffle(plan)
    with out.open('x') as f, out.with_suffix('.process.log').open('w') as log:
        def emit(x):f.write(json.dumps(x,allow_nan=False)+'\n');f.flush()
        import numpy as np
        emit(dict(type='metadata',hardware=hardware(),numpy=np.__version__,profile=a.profile,plan=plan,repeats=a.repeats,seed=8731,topology='single host, separate processes; loopback HTTP',method='randomized mode blocks; warm pools; same integer operations and full scalar per-part reference outside timing, 25ms polling; no TLS'))
        for (k,n,ch),mode,slots in plan:
            backend='numpy' if mode.startswith('vector-') else 'scalar';os.environ['DC_NUMERIC_BACKEND']=backend
            with contextlib.ExitStack() as stack:
                c=pool=None;localmode=mode.removeprefix('vector-')
                if localmode=='pool':pool=stack.enter_context(cf.ProcessPoolExecutor(max_workers=slots,mp_context=mp.get_context('spawn')))
                elif localmode!='serial':
                    root=baseline if mode.startswith('old-') else ROOT;policy=mode.split('-')[1];c=stack.enter_context(cluster(root,policy,slots,log,backend=backend))
                for r in range(-1,a.repeats):
                    try:
                        result=run_remote(c,k,n,ch,slots) if c else local(k,n,ch,localmode,slots,pool,None)
                        ref=aggregate(k,n,[expected(k,x['start'],x['end'],n) for x in partition(k,n,ch)])
                        assert math.isclose(result['result'],ref,rel_tol=1e-12,abs_tol=1e-12)
                        emit(dict(type='warmup' if r==-1 else 'trial',kind=k,size=n,chunk=ch,mode=mode,repeat=r,**result));print(mode,slots,k,n,r,round(result['seconds'],4),flush=True)
                    except Exception as e:
                        emit(dict(type='failure',mode=mode,slots=slots,kind=k,size=n,chunk=ch,repeat=r,error=repr(e)));raise
    return 0
if __name__=='__main__':raise SystemExit(main())
