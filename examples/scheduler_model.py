"""Deterministic virtual-time experiment using the actual scheduler, not real CPUs."""
import heapq,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.state import State
from distributed.compute import estimate_cost, execute

def model(policy,speeds,chunk=100000,target=.5,overhead=.03):
    now=0.;state=State(':memory:',clock=lambda:now,lease=1000,policy=policy,target_seconds=target)
    try:
        for i in range(len(speeds)):state.register(str(i),str(i),1,1,0)
        jid=state.submit('integral',2000000,chunk);events=[];idle=set(range(len(speeds)));assigned=[0]*len(speeds)
        while True:
            for i in sorted(idle):
                tasks=state.claim(str(i),1)
                if tasks:
                    t=tasks[0];cost=estimate_cost(t['kind'],t['args']);heapq.heappush(events,(now+overhead+cost/speeds[i],i,t));idle.remove(i);assigned[i]+=1
            if not events:break
            now,i,t=heapq.heappop(events);idle.add(i)
            assert state.complete(str(i),t['id'],t['token'],execute(t['kind'],t['args']))=='accepted'
        job=state.snapshot(jid)['jobs'][0];assert job['state']=='done' and state.audit()['ok']
        return {'policy':policy,'speeds_cost_units_per_virtual_second':speeds,'target_seconds':target,'overhead_seconds':overhead,'virtual_makespan':now,'task_count':job['counts']['done'],'tasks_per_node':assigned,'result':job['result']}
    finally:state.db.close()

if __name__=='__main__':
    runs=[model(p,s,target=t,overhead=o) for s in ([100000,100000,100000],[400000,100000,25000]) for o in (.03,.15) for t in (.2,.5,1.) for p in ('fixed','adaptive')]
    out={'warning':'Synthetic virtual time. Rates are stipulated; no physical performance inference. Real kernel used for correctness only. Fixed order, no network contention, no churn, idealized cost model.','runs':runs}
    Path('evidence/scheduler-model.json').write_text(json.dumps(out,indent=2)+'\n');print('Wrote',len(runs),'model cases')
