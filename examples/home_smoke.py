"""Exercise new launcher on one Linux host via private TLS IP. Not physical qualification."""
import argparse,json,os,subprocess,sys,tempfile,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark import stop,until
from home_bench import client_from,online,remote
from distributed.api import APIError,Client
from distributed.__main__ import wait
from verify import verify
from node_doctor import check
from research_demo import run as research_demo
ROOT=Path(__file__).resolve().parents[1]
def main():
    p=argparse.ArgumentParser();p.add_argument('--ip',required=True);a=p.parse_args();ps=[];results={}
    with tempfile.TemporaryDirectory() as td:
        folder=Path(td)/'private';coord=folder/'coordinator'
        cmd=[sys.executable,'examples/home.py'];subprocess.run([*cmd,'init','--ip',a.ip,'--out',str(folder)],cwd=ROOT,check=True)
        def launch(*args):
            p=subprocess.Popen([*cmd,*map(str,args)],cwd=ROOT,start_new_session=(os.name=='posix'),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL);ps.append(p);return p
        def server():return launch('server',coord,'--lease','3')
        def worker(node):return launch('join',folder/'workers'/node,'--slots','1',*(['--memory-mb-per-slot','256'] if sys.platform.startswith('linux') else []))
        c=client_from(coord);ids=['fast','weak1','weak2']
        try:
            sp=server();until(lambda:c.call('/api/status'))
            results['tls_preflight']=check(folder/'workers'/'fast',1)
            workers={n:worker(n) for n in ids};until(lambda:{n['id'] for n in online(c)}==set(ids))
            result=remote(c,'stockout',100000,5000,ids);assert result['ok'] and set(result['per_node'])==set(ids);results['three_worker_processes']={n:r['tasks'] for n,r in result['per_node'].items()}
            results['research_demo']=research_demo(c,10000,1000)
            cfg=json.loads((folder/'workers'/'weak1'/'worker.json').read_text());w=Client(cfg['DC_URL'],cfg['DC_WORKER_TOKEN'])
            try:w.call('/api/exchange',dict(node='weak2',count=1,completions=[]));raise AssertionError('identity substitution accepted')
            except APIError as e:assert e.status==403
            results['cross_node_denied']=True
            subprocess.run([*cmd,'leave',str(folder/'workers'/'weak1')],cwd=ROOT,check=True);workers['weak1'].wait(timeout=10);until(lambda:{n['id'] for n in online(c)}=={'fast','weak2'});results['drain_exit']=True
            workers['weak1']=worker('weak1');until(lambda:{n['id'] for n in online(c)}==set(ids));results['rejoin']=True
            jid=c.call('/api/submit',dict(kind='stockout',size=300000,chunk=50000))['job'];until(lambda:any(n['id']=='weak1' and n['active'] for n in online(c)));t=time.monotonic();stop(workers['weak1']);j=wait(c,jid,timeout=120);observed=time.monotonic()-t;assert j['state']=='done' and j['retries']>0 and verify(c,jid)['ok'];results['hard_worker_loss']={'retries':j['retries'],'kill_to_observed_done_s':observed};workers['weak1']=worker('weak1');until(lambda:{n['id'] for n in online(c)}==set(ids))
            jid=c.call('/api/submit',dict(kind='stockout',size=300000,chunk=50000))['job'];until(lambda:any(n['active'] for n in online(c)));stop(sp);time.sleep(4);sp=server();until(lambda:c.call('/api/status'));j=wait(c,jid,timeout=120);assert j['state']=='done' and verify(c,jid)['ok'] and c.call('/api/audit')['ok'];results['coordinator_restart_same_db']={'retries':j['retries'],'verified':True}
            print(json.dumps(dict(ok=True,topology='one Linux host; separate processes; TLS to private IP; no physical separation',**results),indent=2))
        finally:
            for p in reversed(ps):stop(p)
if __name__=='__main__':main()
