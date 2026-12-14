"""Local multi-process benchmark and hard worker-failure experiment."""
import argparse,json,os,platform,signal,socket,subprocess,sys,tempfile,time,random,statistics
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from distributed.__main__ import wait
from distributed.compute import prime_count
ROOT=Path(__file__).resolve().parents[1]
def start(*args,env):
    return subprocess.Popen([sys.executable,'-m','distributed',*args],cwd=ROOT,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=(os.name=='posix'))
def stop(p):
    if os.name=='posix':
        try: os.killpg(p.pid,signal.SIGKILL)
        except ProcessLookupError: pass
    elif p.poll() is None:
        subprocess.run(['taskkill','/F','/T','/PID',str(p.pid)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    p.wait(timeout=5)
def until(fn,timeout=10):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        try:
            v=fn()
            if v:return v
        except (OSError,RuntimeError): pass
        time.sleep(.03)
    raise TimeoutError('condition not reached')
def experiment(size,chunk,workers,fail=False,policy="adaptive",target_seconds=.5,restart=False):
    with tempfile.TemporaryDirectory() as tmp:
        with socket.socket() as s: s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
        env={**os.environ,'DC_URL':f'http://127.0.0.1:{port}','DC_TOKEN':'','DC_WORKER_TOKEN':'','DC_READ_TOKEN':''}; client=Client(env['DC_URL']); procs=[]
        try:
            server_args=('server','--port',str(port),'--db',str(Path(tmp)/'cluster.db'),'--lease','3','--policy',policy,'--target-seconds',str(target_seconds))
            procs.append(start(*server_args,env=env)); until(lambda:client.call('/api/status'))
            for i in range(workers):procs.append(start('worker','--name',f'worker-{i+1}','--slots','1',env=env))
            until(lambda:len([n for n in client.call('/api/status')['nodes'] if n['online']])==workers)
            jid=client.call('/api/submit',dict(kind='primes',size=size,chunk=chunk))['job']; killed=None
            if fail:
                until(lambda:next((n for n in client.call('/api/status')['nodes'] if n['name']=='worker-1' and n['active']>0),None)); stop(procs[1]); killed='worker-1'
            if restart:
                until(lambda: any(n['active'] for n in client.call('/api/status')['nodes'])); stop(procs[0]); time.sleep(.4); procs[0]=start(*server_args,env=env); until(lambda:client.call('/api/status'))
            job=wait(client,jid,timeout=240); assert job['state']=='done',job
            audit=client.call('/api/audit'); assert audit['ok'],audit
            return dict(restarted=restart,audit=audit['ok'],policy=policy,target_seconds=target_seconds,workers=workers,seconds=round(job['elapsed_seconds'],3),result=job['result'],retries=job['retries'],tasks=job['counts'],killed=killed)
        finally:
            for p in reversed(procs):stop(p)
def main():
    p=argparse.ArgumentParser();p.add_argument('--size',type=int,default=1000000);p.add_argument('--chunk',type=int,default=50000);p.add_argument('--repeats',type=int,default=1);p.add_argument('--workers',type=int,nargs='+',default=[1,2,4]);p.add_argument('--policies',nargs='+',choices=['fifo','fixed','adaptive'],default=['fifo','fixed','adaptive']);p.add_argument('--output',default='benchmark.json');args=p.parse_args()
    rows=[]; serial=[]
    for _ in range(args.repeats):
        t=time.perf_counter();expected=prime_count(0,args.size);serial.append(time.perf_counter()-t)
    plan=[(n,p,r) for n in args.workers for p in args.policies for r in range(args.repeats)]
    random.Random(8731).shuffle(plan)
    for n,policy,rep in plan:
        r=experiment(args.size,args.chunk,n,policy=policy);assert r['result']==expected;r['repeat']=rep;rows.append(r);print(r,flush=True)
    failure=experiment(args.size,args.chunk,2,True);assert failure['result']==expected and failure['retries']>=1;print('Failure test:',failure,flush=True)
    restart=experiment(args.size,args.chunk,2,restart=True);assert restart['result']==expected;print('Restart test:',restart,flush=True)
    summary=[]
    for n in args.workers:
        for p in args.policies:
            xs=[x['seconds'] for x in rows if x['workers']==n and x['policy']==p]
            summary.append(dict(workers=n,policy=p,n=len(xs),median=statistics.median(xs),min=min(xs),max=max(xs)))
    out=dict(environment=dict(platform=platform.platform(),python=platform.python_version(),logical_cpus=os.cpu_count(),affinity=len(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,mode='single host / multiple worker processes'),size=args.size,chunk=args.chunk,reference_result=expected,direct_serial_seconds=serial,order_seed=8731,runs=rows,summary=summary,failure=failure,restart=restart)
    Path(args.output).write_text(json.dumps(out,indent=2)+'\n');print('Wrote',args.output)
if __name__=='__main__':main()
