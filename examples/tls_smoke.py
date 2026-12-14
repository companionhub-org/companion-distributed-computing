"""Single-host, non-loopback TLS integration check; not a physical multi-host trial."""
import argparse, json, os, pathlib, subprocess, sys, tempfile, time
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[1]))
from benchmark import start, stop, until
from distributed.api import Client,APIError
from verify import verify

def main():
    p=argparse.ArgumentParser();p.add_argument('--ip',required=True);a=p.parse_args();procs=[]
    with tempfile.TemporaryDirectory() as tmp:
        root=pathlib.Path(tmp)/'creds';subprocess.run([sys.executable,'examples/provision_lan.py','--ip',a.ip,'--nodes','a','b','--out',str(root)],check=True)
        coord=root/'coordinator';admin=json.loads((coord/'admin.json').read_text());base={k:v for k,v in os.environ.items() if not k.startswith('DC_')};os.environ['DC_CA_FILE']=admin['DC_CA_FILE'];c=Client(admin['DC_URL'],admin['DC_TOKEN'])
        try:
            procs.append(start('server','--host',a.ip,'--cert',str(coord/'server.pem'),'--key',str(coord/'server-key.pem'),'--db',str(coord/'db'),env={**base,**admin}));until(lambda:c.call('/api/status'))
            for n in ['a','b']:
                folder=root/'workers'/n; data=json.loads((folder/'worker.json').read_text());procs.append(start('worker','--name',n,'--slots','1',env={**base,**data,'DC_CA_FILE':str(folder/'ca.pem')}))
            until(lambda:len([n for n in c.call('/api/status')['nodes'] if n['online']])==2)
            client_a=Client(admin['DC_URL'],json.loads((root/'workers/a/worker.json').read_text())['DC_WORKER_TOKEN'])
            try:client_a.call('/api/claim',dict(node='b',count=1));raise AssertionError('cross-node accepted')
            except APIError as e:assert e.status==403
            from distributed.__main__ import wait
            jid=c.call('/api/submit',dict(kind='stockout',size=100000,chunk=10000))['job']; job=wait(c,jid); result=verify(c,jid); assert result['ok'] and c.call('/api/audit')['ok']; nodes=c.call('/api/status')['nodes']; assert all(n['completed']>0 for n in nodes)
            print(json.dumps(dict(topology='one host, separate processes, non-loopback IP over TLS',job_result=job['result'],tasks=result['checked_tasks'],verified=result['ok'],node_completions={n['id']:n['completed'] for n in nodes},cross_node_denied=True),indent=2))
        finally:
            for p in reversed(procs):stop(p)
if __name__=='__main__':main()
