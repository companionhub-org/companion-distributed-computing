"""Offline issuance of one extra trusted worker credential; coordinator MUST be stopped."""
import argparse,json,os,re,secrets,socket,shutil,tempfile
from pathlib import Path
from urllib.parse import urlsplit

def issue(folder,node):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',node):raise ValueError('invalid node ID')
    folder=Path(folder).resolve();cfg=json.loads((folder/'admin.json').read_text());url=urlsplit(cfg['DC_URL'])
    try:
        with socket.create_connection((url.hostname,url.port or 443),timeout=1):pass
    except ConnectionRefusedError:pass
    else:raise RuntimeError('coordinator port reachable: stop server first')
    path=folder/'nodes.json';tokens=json.loads(path.read_text());dest=folder.parent/'workers'/node
    if node in tokens or dest.exists():raise ValueError('node ID already exists; no automatic overwrite')
    old=os.umask(0o077);tmp=None
    try:
        dest.mkdir(mode=0o700);token=secrets.token_urlsafe(32)
        try:
            (dest/'ca.pem').write_bytes((folder/'ca.pem').read_bytes());(dest/'worker.json').write_text(json.dumps(dict(DC_NODE_ID=node,DC_WORKER_TOKEN=token,DC_URL=cfg['DC_URL']),indent=2));tokens[node]=token
            with tempfile.NamedTemporaryFile(mode='w',dir=folder,delete=False,encoding='utf-8') as f:tmp=Path(f.name);json.dump(tokens,f,indent=2);f.flush();os.fsync(f.fileno())
            os.replace(tmp,path);tmp=None
        except BaseException:
            shutil.rmtree(dest);raise
    finally:
        if tmp and tmp.exists():tmp.unlink()
        os.umask(old)
    return dest
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('coordinator_folder');p.add_argument('node');p.add_argument('--coordinator-stopped',action='store_true',required=True);a=p.parse_args();print('Transfer only this folder securely:',issue(a.coordinator_folder,a.node));print('Restart same coordinator DB; Windows ACLs must be checked.')
