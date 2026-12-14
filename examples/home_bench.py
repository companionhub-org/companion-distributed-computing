"""Warm-pool comparison and operator-managed LAN runs. Raw JSONL, no credentials logged."""
import argparse,concurrent.futures as cf,contextlib,datetime,json,math,multiprocessing as mp,os,platform,random,socket,statistics,sys,tempfile,time,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.compute import partition
from distributed.worker import timed_execute,resources
from distributed.api import Client
from qualification import aggregate
from benchmark import start,stop,until
from verify import verify

CASES={'coarse':[('stockout',400000,100000)],'research':[('diffusion',50000,5000),('diffusion_strict',50000,5000),('stockout_buffer',100000,10000)],'smoke':[('integral',200000,4000),('stockout',50000,5000),('stockout',300000,25000)],'home':[('integral',400000,4000),('integral',400000,100000),('montecarlo',500000,25000),('stockout',100000,10000),('stockout',500000,25000),('stockout',2000000,50000)],'long':[('stockout',10000000,100000)]}

def utc():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def hardware():
    cpus,mem=resources();p=Path('/sys/fs/cgroup/cpu.max')
    return dict(os=platform.platform(),python=platform.python_version(),processor=platform.processor(),available_cpus=cpus,reported_ram_mib=mem or None,cgroup_cpu_max=p.read_text().strip() if p.exists() else None)
def client_from(folder):
    folder=Path(folder).resolve();d=json.loads((folder/'admin.json').read_text());os.environ['DC_CA_FILE']=str(folder/'ca.pem');return Client(d['DC_URL'],d['DC_TOKEN'])
def online(c):return [n for n in c.call('/api/status')['nodes'] if n['online']]
def get_rows(c,jid):
    rows=[]
    while True:
        p=c.call(f'/api/tasks?job={jid}&offset={len(rows)}&limit=200');rows+=p['tasks']
        if len(rows)>=p['total']:return rows

def delta_metrics(before,after):
    return {k:{m:v-before.get(k,{}).get(m,0) for m,v in d.items()} for k,d in after.items()}

def remote(c,k,n,ch,ids,timeout=1800):
    snap=c.call('/api/status');nodes=[x for x in snap['nodes'] if x['online']];slots=sum(x['slots'] for x in nodes)
    if {x['id'] for x in nodes}!=set(ids) or any(j['state']=='running' for j in snap['jobs']):raise RuntimeError('Expected only listed online nodes, no other running jobs')
    before=c.call('/api/metrics');t=time.perf_counter();jid=c.call('/api/submit',dict(kind=k,size=n,chunk=ch,request_id=uuid.uuid4().hex))['job'];rtts=[]
    while True:
        t0=time.perf_counter();s=c.call('/api/status?job='+jid);rtts.append(time.perf_counter()-t0);j=s['jobs'][0]
        if j['state']!='running':break
        if time.perf_counter()-t>timeout:raise TimeoutError(f'{jid} still running')
        time.sleep(.10)
    elapsed=time.perf_counter()-t;after=c.call('/api/metrics');rows=get_rows(c,jid);verified=verify(c,jid) if j['state']=='done' else {'ok':False};audit=c.call('/api/audit');d=delta_metrics(before,after)
    cpu=sum(r['cpu_seconds'] or 0 for r in rows);per_node={}
    for r in rows:
        if r['state']!='done':continue
        v=per_node.setdefault(r['worker'],dict(tasks=0,items=0,cpu_seconds=0));v['tasks']+=1;v['items']+=r['work_items'];v['cpu_seconds']+=r['cpu_seconds'] or 0
    worker_bytes=sum(d.get(route,{}).get(key,0) for route in ('/api/claim','/api/complete','/api/register','/api/heartbeat','/api/exchange') for key in ('request_body_bytes','response_body_bytes'))
    services=[r['completed_at']-r['started'] for r in rows if r['completed_at'] is not None and r['started'] is not None]
    end_ids={x['id'] for x in s['nodes'] if x['online']};ok=verified['ok'] and audit['ok'] and end_ids==set(ids) and j['retries']==0
    return dict(ok=ok,seconds=elapsed,server_job_seconds=j['elapsed_seconds'],result=j['result'],slots=slots,task_cpu_seconds=cpu,slot_cpu_fraction=cpu/(slots*elapsed),throughput_items_s=n/elapsed,worker_http_body_bytes=worker_bytes,status_rtt_samples_s=rtts,status_rtt_median_s=statistics.median(rtts),task_service_median_s=statistics.median(services) if services else None,task_rows=rows,per_node=per_node,route_counters=d,verification=verified,audit=audit,retries=j['retries'],nodes=nodes,final_online_ids=sorted(end_ids),policy=snap['policy'],job_id=jid)

def local(k,n,ch,mode,slots,pool,joblib_pool):
    parts=partition(k,n,ch);t=time.perf_counter()
    if mode=='serial':out=[timed_execute(k,x) for x in parts]
    elif mode=='pool':out=list(pool.map(timed_execute,[k]*len(parts),parts))
    else:
        from joblib import delayed
        out=joblib_pool(delayed(timed_execute)(k,x) for x in parts)
    elapsed=time.perf_counter()-t;cpu=sum(x[1] for x in out);return dict(ok=True,seconds=elapsed,result=aggregate(k,n,[x[0] for x in out]),slots=1 if mode=='serial' else slots,task_cpu_seconds=cpu,slot_cpu_fraction=cpu/(elapsed*(1 if mode=='serial' else slots)),throughput_items_s=n/elapsed)

@contextlib.contextmanager
def loopback(slots):
    with tempfile.TemporaryDirectory() as td:
        with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        url=f'http://127.0.0.1:{port}';env={k:v for k,v in os.environ.items() if not k.startswith('DC_')};env['DC_URL']=url;c=Client(url);procs=[];ids=[f'w{i}' for i in range(slots)]
        try:
            procs.append(start('server','--port',str(port),'--db',str(Path(td)/'db'),'--policy','fixed',env=env));until(lambda:c.call('/api/status'))
            for node in ids:procs.append(start('worker','--name',node,'--node-id',node,'--slots','1',env=env))
            until(lambda:{n['id'] for n in online(c)}==set(ids));yield c,ids
        finally:
            for p in reversed(procs):stop(p)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--mode',choices=['local','cluster','lab'],required=True);p.add_argument('--profile',choices=CASES,default='home');p.add_argument('--repeats',type=int,default=10);p.add_argument('--slots',type=int,default=2);p.add_argument('--config');p.add_argument('--nodes',nargs='+');p.add_argument('--label',required=True);p.add_argument('--output',required=True);p.add_argument('--joblib',action='store_true');p.add_argument('--cooldown',type=float,default=2);p.add_argument('--seed',type=int,default=8731);a=p.parse_args()
    if a.repeats<1 or a.slots<1 or a.cooldown<0:p.error('positive repeats/slots; nonnegative cooldown')
    if a.mode=='cluster' and (not a.config or not a.nodes):p.error('cluster mode requires coordinator folder and exact nodes')
    if a.mode=='cluster' and a.joblib:p.error('joblib is a local baseline only')
    if a.mode!='cluster' and a.slots>min(61 if os.name=='nt' else 128,resources()[0]):p.error('too many slots for host')
    cases=CASES[a.profile];path=Path(a.output);path.parent.mkdir(parents=True,exist_ok=True);bad=0
    with contextlib.ExitStack() as stack:
        f=stack.enter_context(path.open('x',encoding='utf-8'))
        def emit(d):f.write(json.dumps(dict(utc=utc(),**d),allow_nan=False)+'\n');f.flush()
        pool=joblib_pool=None;joblib_version=None;client=ids=None
        modes=[]
        if a.mode in ('local','lab'):
            modes=['serial','pool'];pool=stack.enter_context(cf.ProcessPoolExecutor(max_workers=a.slots,mp_context=mp.get_context('spawn')))
            if a.joblib:
                import joblib
                joblib_version=joblib.__version__;joblib_pool=stack.enter_context(joblib.Parallel(n_jobs=a.slots,backend='loky'));modes.append('joblib')
        if a.mode=='lab':client,ids=stack.enter_context(loopback(a.slots));modes.append('cluster')
        if a.mode=='cluster':client=client_from(a.config);ids=a.nodes;modes=['cluster']
        emit(dict(type='metadata',label=a.label,mode=a.mode,profile=a.profile,repeats=a.repeats,seed=a.seed,hardware=hardware(),cases=cases,local_slots=a.slots,requested_nodes=ids,joblib_version=joblib_version,topology='single host lab' if a.mode=='lab' else 'operator-attested physical topology required' if a.mode=='cluster' else 'single local host',warmup='one per case/mode excluded; persistent workers/pools; verification outside timing',cooldown_s=a.cooldown))
        plan=[(k,n,ch,m,r) for k,n,ch in cases for m in modes for r in range(a.repeats)];random.Random(a.seed).shuffle(plan)
        warm=[(k,n,ch,m,-1) for k,n,ch in cases for m in modes];random.Random(a.seed+1).shuffle(warm)
        refs={}
        for k,n,ch,m,r in warm+plan:
            try:
                out=remote(client,k,n,ch,ids) if m=='cluster' else local(k,n,ch,m,a.slots,pool,joblib_pool)
                key=(k,n,ch)
                if key not in refs:refs[key]=out['result']
                out['ok']=bool(out['ok'] and math.isclose(refs[key],out['result'],rel_tol=1e-12,abs_tol=1e-12));bad+=not out['ok']
                emit(dict(type='warmup' if r<0 else 'trial',kind=k,size=n,chunk=ch,execution=m,repeat=r,**out));print(k,n,m,r,round(out['seconds'],3),out['ok'],flush=True)
            except Exception as e:
                emit(dict(type='failure',kind=k,size=n,chunk=ch,execution=m,repeat=r,error=type(e).__name__+': '+str(e)));raise
            time.sleep(a.cooldown)
    return int(bool(bad))
if __name__=='__main__':raise SystemExit(main())
