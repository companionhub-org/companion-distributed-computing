"""Exercise mixed-version legacy jobs on a loopback-only private test host."""
import argparse,json,os,socket,subprocess,sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client
from distributed.__main__ import wait
from benchmark import stop,until
from verify import verify
ROOT=Path(__file__).resolve().parents[1]

def run(server_root,worker_root):
    with tempfile.TemporaryDirectory() as td:
        with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
        url=f'http://127.0.0.1:{port}';env={k:v for k,v in os.environ.items() if not k.startswith('DC_') and k!='PYTHONPATH'};env['DC_URL']=url;c=Client(url);ps=[]
        def launch(root,*args):
            p=subprocess.Popen([sys.executable,'-m','distributed',*args],cwd=root,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=os.name=='posix');ps.append(p)
        try:
            launch(server_root,'server','--port',str(port),'--db',str(Path(td)/'db'),'--policy','fixed');until(lambda:c.call('/api/status'))
            launch(worker_root,'worker','--name','compat','--node-id','compat','--slots','1');until(lambda:len(c.call('/api/status')['nodes'])==1)
            jid=c.call('/api/submit',dict(kind='primes',size=10000,chunk=1000))['job'];j=wait(c,jid);assert j['result']==1229 and j['state']=='done' and verify(c,jid)['ok'] and c.call('/api/audit')['ok'];return dict(result=j['result'],parts=j['counts']['done'],retries=j['retries'],verified=True)
        finally:
            for p in reversed(ps):stop(p)
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--baseline',required=True);a=p.parse_args();old=Path(a.baseline).resolve();print(json.dumps(dict(old_coordinator_new_worker=run(old,ROOT),new_coordinator_old_worker=run(ROOT,old),topology='single host loopback HTTP; old kernels only'),indent=2))
