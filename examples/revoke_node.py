"""Offline revoke of a trusted node; preserve evidence, never expose secret values."""
import argparse,json,os,re,socket,tempfile
from pathlib import Path
from urllib.parse import urlsplit

def revoke(folder,node):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',node):raise ValueError('invalid node ID')
    folder=Path(folder).resolve();cfg=json.loads((folder/'admin.json').read_text());url=urlsplit(cfg['DC_URL'])
    try:
        with socket.create_connection((url.hostname,url.port or 443),timeout=1):pass
    except ConnectionRefusedError:pass
    else:raise RuntimeError('coordinator port reachable: stop server first')
    path=folder/'nodes.json';tokens=json.loads(path.read_text())
    if node not in tokens:raise ValueError('unknown node ID')
    if len(tokens)<=1:raise ValueError('last node: retire the cluster instead')
    del tokens[node];old=os.umask(0o077);tmp=None
    try:
        with tempfile.NamedTemporaryFile(mode='w',dir=folder,delete=False,encoding='utf-8') as f:
            tmp=Path(f.name);json.dump(tokens,f,indent=2);f.flush();os.fsync(f.fileno())
        os.replace(tmp,path);tmp=None
    finally:
        if tmp and tmp.exists():tmp.unlink()
        os.umask(old)
    return node
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('coordinator_folder');p.add_argument('node');p.add_argument('--coordinator-stopped',action='store_true',required=True);a=p.parse_args();print('Credential revoked for',revoke(a.coordinator_folder,a.node));print('Restart coordinator; old leases expire. Remove old worker credential copies securely. History remains.')
