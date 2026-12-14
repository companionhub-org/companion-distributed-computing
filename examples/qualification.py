"""Single-host qualification: identical partition/kernel across three execution modes.
No external frameworks; JSONL flushed per trial. Run in an otherwise idle environment."""
import argparse, concurrent.futures as cf, json, math, multiprocessing as mp, os, platform, random, socket, statistics, sys, tempfile, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.compute import partition, execute, aggregate
from distributed.worker import timed_execute
from distributed.api import Client
from benchmark import start, stop, until

def local(kind,size,chunk,slots):
    parts=partition(kind,size,chunk); t=time.perf_counter()
    if slots==0: results=[timed_execute(kind,p) for p in parts]
    else:
        with cf.ProcessPoolExecutor(max_workers=slots,mp_context=mp.get_context('spawn')) as pool:
            results=list(pool.map(timed_execute,[kind]*len(parts),parts))
    elapsed=time.perf_counter()-t; cpu=sum(r[1] for r in results)
    return dict(seconds=elapsed,result=aggregate(kind,size,[r[0] for r in results]),task_cpu_seconds=cpu,slot_cpu_fraction=cpu/(elapsed*max(1,slots)),tasks=len(parts))

def remote(kind,size,chunk,slots,*,fail=False):
    with tempfile.TemporaryDirectory() as tmp:
        with socket.socket() as s: s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
        env={**os.environ,'DC_URL':f'http://127.0.0.1:{port}','DC_TOKEN':'','DC_WORKER_TOKEN':'','DC_READ_TOKEN':'','DC_NODE_ID':'','DC_NODE_TOKENS_FILE':''}; client=Client(env['DC_URL']); procs=[]
        try:
            t0=time.perf_counter(); procs.append(start('server','--port',str(port),'--db',str(Path(tmp)/'db'),'--lease','3','--policy','fixed',env=env)); until(lambda:client.call('/api/status'))
            for i in range(slots): procs.append(start('worker','--name',f'w{i}','--slots','1',env=env))
            until(lambda:len([n for n in client.call('/api/status')['nodes'] if n['online']])==slots)
            setup=time.perf_counter()-t0; before=client.call('/api/metrics'); t=time.perf_counter(); jid=client.call('/api/submit',dict(kind=kind,size=size,chunk=chunk))['job']; killed=None; kill_wall=None
            if fail:
                until(lambda:next((n for n in client.call('/api/status')['nodes'] if n['name']=='w0' and n['active']),None)); kill_wall=time.time(); stop(procs[1]); killed=time.perf_counter()
            rtts=[]
            while True:
                a=time.perf_counter(); snap=client.call('/api/status?job='+jid); job=snap['jobs'][0]; rtts.append(time.perf_counter()-a)
                if job['state']!='running': break
                if time.perf_counter()-t>180: raise TimeoutError('job deadline')
                time.sleep(.05)
            end=time.perf_counter(); after=client.call('/api/metrics'); assert job['state']=='done',job
            rows=[]; offset=0
            while True:
                page=client.call(f'/api/tasks?job={jid}&offset={offset}&limit=200'); rows.extend(page['tasks']); offset+=len(page['tasks'])
                if offset>=page['total']: break
            assert client.call('/api/audit')['ok']; cpu=sum(r['cpu_seconds'] for r in rows); elapsed=end-t
            delta={k:{m:v-before.get(k,{}).get(m,0) for m,v in d.items()} for k,d in after.items()}
            worker_routes=['/api/claim','/api/complete','/api/heartbeat','/api/register','/api/exchange']; worker_bytes=sum(delta.get(k,{}).get(m,0) for k in worker_routes for m in ['request_body_bytes','response_body_bytes'])
            service=[r['completed_at']-r['started'] for r in rows]; return dict(seconds=elapsed,server_job_seconds=job['elapsed_seconds'],setup_seconds=setup,result=job['result'],task_cpu_seconds=cpu,slot_cpu_fraction=cpu/(elapsed*slots),tasks=len(rows),worker_body_bytes=worker_bytes,route_counters=delta,status_rtt_median_seconds=statistics.median(rtts),status_rtt_samples_seconds=rtts,task_service_median_seconds=statistics.median(service),task_service_seconds=service,retries=job['retries'],kill_to_job_done_seconds=end-killed if killed else None,kill_request_to_retry_seconds=min((e['at']-kill_wall for e in snap['events'] if e['type']=='retry' and jid in e['message'] and e['at']>=kill_wall),default=None) if kill_wall else None,kill_request_to_reassignment_seconds=min((r['started']-kill_wall for r in rows if r['attempts']>1 and r['started']>=kill_wall),default=None) if kill_wall else None,task_rows=rows)
        finally:
            for p in reversed(procs): stop(p)

def main():
    p=argparse.ArgumentParser(); p.add_argument('--output',default='evidence/qualification.jsonl'); p.add_argument('--repeats',type=int,default=3); p.add_argument('--slots',nargs='+',type=int,default=[1,2,4]); p.add_argument('--profile',choices=['quick','full','stockout-scale'],default='quick'); a=p.parse_args()
    cases=[('primes',300000,30000),('integral',400000,4000),('stockout',100000,10000)] if a.profile=='quick' else [('primes',3000000,100000),('integral',5000000,10000),('stockout',500000,25000),('integral',5000000,250000)]
    if a.profile=='stockout-scale': cases=[('stockout',500000,25000)]
    path=Path(a.output); path.parent.mkdir(parents=True,exist_ok=True)
    try: quota=Path('/sys/fs/cgroup/cpu.max').read_text().strip()
    except OSError: quota=None
    meta=dict(type='metadata',environment=dict(platform=platform.platform(),python=platform.python_version(),cpus=os.cpu_count(),affinity=len(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,cgroup_cpu_max=quota,mode='one host, separate processes, loopback HTTP; no TLS'),seed=8731,profile=a.profile,repeats=a.repeats,cases=cases,slots=a.slots)
    plan=[(k,n,c,m,s,r) for k,n,c in cases for m,s in [('serial',0)]+[(m,s) for m in ['pool','http'] for s in a.slots] for r in range(a.repeats)]; random.Random(8731).shuffle(plan)
    refs={(k,n,c):aggregate(k,n,[execute(k,x) for x in partition(k,n,c)]) for k,n,c in cases}
    with path.open('w') as f:
        def emit(d): f.write(json.dumps(d,allow_nan=False)+'\n'); f.flush()
        emit(meta)
        for k,n,c,m,s,r in plan:
            out=remote(k,n,c,s) if m=='http' else local(k,n,c,s); assert math.isclose(out['result'],refs[k,n,c],rel_tol=1e-12,abs_tol=1e-12)
            emit(dict(type='trial',kind=k,size=n,chunk=c,mode=m,slots=s,repeat=r,**out)); print(k,m,s,r,round(out['seconds'],3),flush=True)
        k,n,c='stockout',100000,10000; out=remote(k,n,c,2,fail=True); assert out['retries']>=1 and math.isclose(out['result'],aggregate(k,n,[execute(k,x) for x in partition(k,n,c)]),rel_tol=1e-12); emit(dict(type='failure',kind=k,size=n,chunk=c,mode='http',slots=2,**out)); print('failure',out['retries'],out['seconds'],flush=True)
if __name__=='__main__': main()
