"""Independent local recomputation of completed job tasks (not inline Byzantine validation)."""
import argparse,json,math,os,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from distributed.compute import execute_reference as execute
from qualification import aggregate

def verify(client,jid):
    jobs=client.call('/api/status?job='+jid)['jobs']; assert len(jobs)==1 and jobs[0]['state']=='done','completed job required'
    job=jobs[0]; rows=[]; offset=0
    while True:
        page=client.call(f'/api/tasks?job={jid}&offset={offset}&limit=200'); rows+=page['tasks']; offset+=len(page['tasks'])
        if offset>=page['total']: break
    errors=[]; values=[]; pos=0
    for row in sorted(rows,key=lambda r:r['args']['start']):
        args=row['args']; expected=execute(job['kind'],args); values.append(expected)
        if row['state']!='done' or args['start']!=pos or args['size']!=job['size']: errors.append(row['id']+': coverage/state')
        pos=args['end']; actual=row['result']
        if actual is None or (not math.isclose(actual,expected,rel_tol=1e-12,abs_tol=1e-12) if job['kind']=='integral' else actual!=expected): errors.append(row['id']+': wrong result')
    if pos!=job['size']: errors.append('range coverage')
    expected=aggregate(job['kind'],job['size'],values)
    if not math.isclose(job['result'],expected,rel_tol=1e-12,abs_tol=1e-12): errors.append('aggregate mismatch')
    return dict(job=jid,ok=not errors,checked_tasks=len(rows),expected=expected,actual=job['result'],errors=errors)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('job');a=p.parse_args(); result=verify(Client(os.getenv('DC_URL','http://127.0.0.1:8765'),os.getenv('DC_TOKEN','')),a.job);print(json.dumps(result,indent=2));sys.exit(0 if result['ok'] else 1)
