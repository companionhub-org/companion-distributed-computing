"""Private LAN setup with explicit credentials. No discovery, telemetry or public exposure."""
import argparse,json,os,subprocess,sys,platform
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.worker import resources,validate_limits
ROOT=Path(__file__).resolve().parents[1]
def run(*args): return subprocess.call([sys.executable,*map(str,args)],cwd=ROOT)
def config(folder, filename):
    p=Path(folder).expanduser().resolve()/filename
    if not p.is_file(): raise ValueError(f'Configuration missing: {p}')
    return p

def main():
    p=argparse.ArgumentParser(description=__doc__); sub=p.add_subparsers(dest='cmd',required=True)
    a=sub.add_parser('init');a.add_argument('--ip',required=True);a.add_argument('--nodes',nargs='+',default=['fast','weak1','weak2']);a.add_argument('--out',required=True)
    a=sub.add_parser('server');a.add_argument('folder');a.add_argument('--policy',choices=['fixed','adaptive','guided'],default='fixed');a.add_argument('--lease',type=float,default=8);a.add_argument('--target-seconds',type=float,default=.5)
    a=sub.add_parser('join');a.add_argument('folder');a.add_argument('--slots',type=int,default=1);a.add_argument('--memory-mb-per-slot',type=int,default=0);a.add_argument('--backend',choices=['scalar','numpy'],default='scalar')
    a=sub.add_parser('leave');a.add_argument('folder')
    a=sub.add_parser('doctor');a.add_argument('folder');a.add_argument('--slots',type=int,default=1)
    for action in ('invite','revoke'):
        a=sub.add_parser(action);a.add_argument('folder');a.add_argument('node');a.add_argument('--coordinator-stopped',action='store_true',required=True)
    a=sub.add_parser('admin');a.add_argument('folder');a.add_argument('command',nargs=argparse.REMAINDER)
    sub.add_parser('info');a=p.parse_args()
    try:
        if a.cmd=='info':
            cpus,ram=resources();print(json.dumps(dict(os=platform.platform(),python=platform.python_version(),processor=platform.processor(),available_logical_cpus=cpus,ram_mib=ram or None,physical_device='operator must attest'),indent=2));return 0
        if a.cmd=='init': return run('examples/provision_lan.py','--ip',a.ip,'--nodes',*a.nodes,'--out',Path(a.out).resolve())
        if a.cmd=='doctor': return run('examples/node_doctor.py',Path(a.folder).resolve(),'--slots',a.slots)
        if a.cmd in ('invite','revoke'): return run('examples/'+('invite_node.py' if a.cmd=='invite' else 'revoke_node.py'),Path(a.folder).resolve(),a.node,'--coordinator-stopped')
        if a.cmd=='leave':
            cfg=config(a.folder,'worker.json');(cfg.parent/'stop.request').touch();print('Stop requested. Worker drains active tasks if connected; check terminal. Ctrl+C if immediate exit is necessary.');return 0
        if a.cmd=='join':
            cfg=config(a.folder,'worker.json');validate_limits(a.slots,a.memory_mb_per_slot);(cfg.parent/'stop.request').unlink(missing_ok=True); name=json.loads(cfg.read_text())['DC_NODE_ID'];print(f'Voluntary worker {name}: {a.slots} task processes; memory per child {a.memory_mb_per_slot or "uncapped"} MiB. Ctrl+C to stop or home.py leave to drain.',flush=True)
            return run('examples/lan_launch.py',cfg,'worker','--name',name,'--slots',a.slots,'--memory-mb-per-slot',a.memory_mb_per_slot,'--stop-file',cfg.parent/'stop.request','--backend',a.backend)
        cfg=config(a.folder,'admin.json')
        if a.cmd=='admin':
            if not a.command or a.command[0] not in ('status','submit','audit','metrics','tasks','cancel','prune'): p.error('expected an admin command')
            return run('examples/lan_launch.py',cfg,*a.command)
        from urllib.parse import urlsplit
        host=urlsplit(json.loads(cfg.read_text())['DC_URL']).hostname
        return run('examples/lan_launch.py',cfg,'server','--host',host,'--cert',cfg.parent/'server.pem','--key',cfg.parent/'server-key.pem','--db',cfg.parent/'cluster.db','--policy',a.policy,'--lease',a.lease,'--target-seconds',a.target_seconds)
    except (ValueError,OSError,KeyError) as exc: print(exc,file=sys.stderr);return 1
    except KeyboardInterrupt: return 130
if __name__=='__main__': raise SystemExit(main())
