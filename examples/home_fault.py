"""Record operator-triggered failure/recovery; no physical-device attestation inferred."""
import argparse,datetime,json,os,sys,time,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from home_bench import client_from,online,get_rows,utc
from distributed.api import APIError
from verify import verify

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--nodes',nargs='+',required=True);p.add_argument('--fault',choices=['worker','coordinator'],required=True);p.add_argument('--target');p.add_argument('--size',type=int,default=2000000);p.add_argument('--chunk',type=int,default=250000);p.add_argument('--output',required=True);p.add_argument('--timeout',type=float,default=1800);a=p.parse_args()
    if a.fault=='worker' and (a.target not in a.nodes or len(a.nodes)<2):p.error('worker fault requires target and survivor')
    c=client_from(a.config);nodes=online(c);ids=set(a.nodes)
    if {n['id'] for n in nodes}!=ids or any(j['state']=='running' for j in c.call('/api/status')['jobs']):raise RuntimeError('Expected exact node set and idle cluster')
    path=Path(a.output);path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x',encoding='utf-8') as f:
        def emit(d):f.write(json.dumps(dict(utc=utc(),**d),allow_nan=False)+'\n');f.flush()
        emit(dict(type='metadata',fault=a.fault,target=a.target,nodes=nodes,size=a.size,chunk=a.chunk,topology='operator attestation required; record actual disconnect and restart timestamps separately'))
        t=time.monotonic();jid=c.call('/api/submit',dict(kind='stockout',size=a.size,chunk=a.chunk,request_id=uuid.uuid4().hex))['job'];prompted=False;outage=False;events={};observed_target_offline=False
        while time.monotonic()-t<a.timeout:
            try:
                s=c.call('/api/status?job='+jid);j=s['jobs'][0];ns=s['nodes'];events.update({e['id']:e for e in s['events']});emit(dict(type='sample',elapsed_s=time.monotonic()-t,job=j,nodes=ns,events=s['events']))
                if a.fault=='worker' and prompted and any(n['id']==a.target and not n['online'] for n in ns):observed_target_offline=True
                if not prompted and any(n['active'] and (a.fault=='coordinator' or n['id']==a.target) for n in ns):
                    prompted=True;emit(dict(type='prompt',elapsed_s=time.monotonic()-t));print('ACTION NOW:',('stop coordinator, wait 12 s, restart using SAME database' if a.fault=='coordinator' else f'disconnect or terminate {a.target}; leave offline until job completes'),'; note UTC action timestamps manually.',flush=True)
                if j['state']!='running':break
            except (OSError,RuntimeError) as exc:
                if isinstance(exc,APIError) and exc.status in (401,403):raise
                outage=True;emit(dict(type='connection_failure',elapsed_s=time.monotonic()-t,error=type(exc).__name__));time.sleep(.75)
            time.sleep(.2)
        else:raise TimeoutError(f'job {jid} may remain active')
        elapsed=time.monotonic()-t;rows=get_rows(c,jid);checked=verify(c,jid) if j['state']=='done' else {'ok':False};audit=c.call('/api/audit')
        # A retry alone is not proof of a physical disconnection. Operator evidence is mandatory.
        candidate=prompted and checked['ok'] and audit['ok'] and (outage if a.fault=='coordinator' else observed_target_offline and j['retries']>0)
        emit(dict(type='summary',candidate_pass=candidate,physical_pass=False,elapsed_s=elapsed,job=j,verification=checked,audit=audit,connection_failure_observed=outage,target_offline_observed=observed_target_offline,task_rows=rows,observed_events=list(events.values()),note='Combine with actual UTC action record and hardware manifest. Rejoin and verify a second job separately.'))
        print('Candidate pass:',candidate,'; physical PASS requires operator evidence and reconnect test.');return 0 if candidate else 1
if __name__=='__main__':raise SystemExit(main())
