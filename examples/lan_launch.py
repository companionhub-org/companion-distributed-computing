"""Load trial credentials from a private JSON file without putting secrets on CLI."""
import argparse,json,os,subprocess,sys
from pathlib import Path
from urllib.parse import urlsplit
import re

def load_config(cfg):
    data=json.loads(cfg.read_text())
    keys={'DC_NODE_ID','DC_WORKER_TOKEN','DC_URL'} if cfg.name=='worker.json' else {'DC_TOKEN','DC_READ_TOKEN','DC_NODE_TOKENS_FILE','DC_CA_FILE','DC_URL'} if cfg.name=='admin.json' else set()
    if not isinstance(data,dict) or not keys or set(data)!=keys or not all(isinstance(v,str) for v in data.values()):
        raise ValueError('unexpected configuration fields')
    u=urlsplit(data['DC_URL'])
    if u.scheme!='https' or not u.hostname or u.username or u.password or u.path not in ('','/') or u.query or u.fragment:
        raise ValueError('private HTTPS origin required')
    if cfg.name=='worker.json' and (not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',data['DC_NODE_ID']) or len(data['DC_WORKER_TOKEN'])<32):
        raise ValueError('invalid node credentials')
    return data

def main():
    p=argparse.ArgumentParser();p.add_argument('config');p.add_argument('args',nargs=argparse.REMAINDER);a=p.parse_args(); cfg=Path(a.config).resolve();data=load_config(cfg);env={k:v for k,v in os.environ.items() if not k.startswith('DC_')};env.update(data)
    if cfg.name=='admin.json':
        env['DC_CA_FILE']=str(cfg.parent/'ca.pem');env['DC_NODE_TOKENS_FILE']=str(cfg.parent/'nodes.json')
    if cfg.name=='worker.json':
        if not a.args or a.args[0]!='worker': p.error('worker config only supports worker command')
        env['DC_CA_FILE']=str(cfg.parent/'ca.pem')
    root=Path(__file__).resolve().parents[1];return subprocess.call([sys.executable,'-m','distributed',*a.args],env=env,cwd=root)
if __name__=='__main__':raise SystemExit(main())
