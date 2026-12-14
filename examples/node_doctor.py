"""Check local worker resources and trusted TLS reachability without registering a node."""
import argparse,json,socket,ssl,sys
from pathlib import Path
from urllib.parse import urlsplit
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.worker import resources,validate_limits

def check(folder,slots):
    folder=Path(folder);cfg=json.loads((folder/'worker.json').read_text());u=urlsplit(cfg['DC_URL']);validate_limits(slots)
    if u.scheme!='https' or not u.hostname or u.username or u.password or u.path not in ('','/') or u.query or u.fragment:raise ValueError('invalid private HTTPS origin')
    if not isinstance(cfg.get('DC_WORKER_TOKEN'),str) or len(cfg['DC_WORKER_TOKEN'])<32:raise ValueError('missing strong worker credential')
    context=ssl.create_default_context(cafile=str(folder/'ca.pem'))
    with socket.create_connection((u.hostname,u.port or 443),timeout=5) as raw:
        with context.wrap_socket(raw,server_hostname=u.hostname) as tls:version=tls.version()
    cpus,ram=resources();return dict(ok=True,tls=version,logical_cpus=cpus,ram_mib=ram or None,requested_slots=slots,note='TLS reachability only; credential accepted only after join. No node registered.')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('folder');p.add_argument('--slots',type=int,default=1);a=p.parse_args()
    try:print(json.dumps(check(a.folder,a.slots),indent=2))
    except (OSError,ValueError,KeyError):print('Preflight failed: check private network, server, config, CA certificate and slot limit.',file=sys.stderr);sys.exit(1)
