"""Reproducible single-host comparison: exact v0.4.1 checkout vs v0.4.2.
Pass --baseline pointing at the physical qualification source tree. No physical claims.
"""
import argparse, concurrent.futures as cf, contextlib, functools, json, math, multiprocessing as mp, os, random, socket, statistics, subprocess, sys, tempfile, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from distributed.compute import execute, aggregate, partition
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
def cluster(root,policy,slots,log,*,legacy=False):
    with tempfile.TemporaryDirectory() as td:
        with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        url=f'http://127.0.0.1:{port}';env={k:v for k,v in os.environ.items() if not k.startswith('DC_') and k!='PYTHONPATH'};env['DC_URL']=url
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
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--baseline',required=True);p.add_argument('--out',required=True);p.add_argument('--repeats',type=int,default=3);p.add_argument('--slots',type=int,default=2);p.add_argument('--profile',choices=['main','scale','research','transport','coarse','chunks'],default='main');a=p.parse_args();baseline=Path(a.baseline).resolve();out=Path(a.out);out.parent.mkdir(parents=True,exist_ok=True)
    if a.profile=='chunks':cases=[('stockout',200000,ch) for ch in (1000,5000,10000,50000,100000)];configs=[(m,a.slots) for m in ('new-fixed','pool')]
    elif a.profile=='coarse':cases=[('stockout',400000,100000)];configs=[(m,a.slots) for m in ('old-fixed','old-adaptive','new-fixed','new-guided')]
    elif a.profile=='scale':cases=[('stockout',200000,10000),('integral',100000,1000)];configs=[('new-fixed',s) for s in (1,2,4)]
    elif a.profile=='research':cases=[('diffusion',30000,3000),('diffusion_strict',30000,3000),('stockout_buffer',50000,5000)];configs=[(m,a.slots) for m in ('serial','pool','new-fixed')]
    elif a.profile=='transport':cases=[('integral',100000,1000),('stockout',100000,5000)];configs=[(m,a.slots) for m in ('new-fixed','new-legacy')]
    else:cases=CASES;configs=[(m,a.slots) for m in MODES]
    rng=random.Random(8731);rng.shuffle(configs)
    with out.open('x') as f, out.with_suffix('.process.log').open('w') as log:
        def emit(x):f.write(json.dumps(x,allow_nan=False)+'\n');f.flush()
        emit(dict(type='metadata',hardware=hardware(),profile=a.profile,cases=cases,configs=configs,repeats=a.repeats,seed=8731,topology='single host, separate local processes; loopback HTTP',method='mode blocks randomized, within-block trials randomized; one warmup/case/mode, warm pool; identical deterministic kernel; exact cached per-part recomputation outside timing; wall includes 25ms polling; no TLS or external framework'))
        for mode,slots in configs:
            with contextlib.ExitStack() as stack:
                c=pool=None
                if mode=='pool':pool=stack.enter_context(cf.ProcessPoolExecutor(max_workers=slots,mp_context=mp.get_context('spawn')))
                elif mode!='serial':
                    root=baseline if mode.startswith('old-') else ROOT;policy=mode.split('-')[1] if mode!='new-legacy' else 'fixed';c=stack.enter_context(cluster(root,policy,slots,log,legacy=mode=='new-legacy'))
                plan=[(*case,-1) for case in cases];trials=[(*case,r) for case in cases for r in range(a.repeats)];rng.shuffle(plan);rng.shuffle(trials)
                for k,n,ch,r in plan+trials:
                    try:
                        result=run_remote(c,k,n,ch,slots) if c else local(k,n,ch,mode,slots,pool,None)
                        ref=aggregate(k,n,[expected(k,x['start'],x['end'],n) for x in partition(k,n,ch)])
                        assert math.isclose(result['result'],ref,rel_tol=1e-12,abs_tol=1e-12)
                        emit(dict(type='warmup' if r==-1 else 'trial',kind=k,size=n,chunk=ch,mode=mode,repeat=r,**result));print(mode,slots,k,n,r,round(result['seconds'],3),flush=True)
                    except Exception as e:
                        emit(dict(type='failure',mode=mode,slots=slots,kind=k,size=n,chunk=ch,repeat=r,error=repr(e)));raise
    return 0
if __name__=='__main__':raise SystemExit(main())
