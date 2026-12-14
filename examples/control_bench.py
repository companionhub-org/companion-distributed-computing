"""Coordinator-only transaction benchmark. No processes/network; exact old/new state machine."""
import argparse, importlib, json, os, random, statistics, subprocess, sys, tempfile, time
from pathlib import Path

def run(root, slots, parts):
    with tempfile.TemporaryDirectory() as td:
        code='''import json,sys,time
from distributed.state import State
s=State(sys.argv[1],policy='fixed');slots,parts=map(int,sys.argv[2:]);s.register('w','worker',slots,slots,0);j=s.submit('primes',parts,1); commits=[0]
def trace(q):
 if q=='COMMIT': commits[0]+=1
from distributed.compute import execute
values=[execute('primes',dict(start=i,end=i+1,size=parts)) for i in range(parts)]
s.db.set_trace_callback(trace);start=time.perf_counter();tasks=s.exchange('w',[],slots)['tasks'];rounds=1
while tasks:
 result=s.exchange('w',[dict(task_id=t['id'],token=t['token'],result=values[t['args']['start']]) for t in tasks],slots);tasks=result['tasks'];rounds+=1
elapsed=time.perf_counter()-start;s.db.set_trace_callback(None)
assert s.audit()['ok'] and s.snapshot(j)['jobs'][0]['counts']=={'done':parts} and s.snapshot(j)['jobs'][0]['result']==sum(values)
print(json.dumps(dict(seconds=elapsed,commits=commits[0],exchanges=rounds,parts=parts,slots=slots,parts_per_s=parts/elapsed)))
s.db.close()'''
        # Precomputed exact results isolate coordinator overhead, not compute throughput.
        env={k:v for k,v in os.environ.items() if k!='PYTHONPATH' and not k.startswith('DC_')}
        return json.loads(subprocess.check_output([sys.executable,'-c',code,str(Path(td)/'db'),str(slots),str(parts)],cwd=root,env=env))
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--baseline',required=True);p.add_argument('--out',required=True);p.add_argument('--repeats',type=int,default=5);a=p.parse_args();root=Path(__file__).resolve().parents[1];plan=[(mode,s,r) for mode in ('old','new') for s in (1,8,32) for r in range(a.repeats)];random.Random(421).shuffle(plan)
    with Path(a.out).open('x') as f:
        for mode,s,r in plan:
            out=run(a.baseline if mode=='old' else root,s,1000);f.write(json.dumps(dict(mode=mode,repeat=r,**out))+'\n');f.flush()
