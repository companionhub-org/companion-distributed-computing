"""Generate private trial credentials and CA-signed IP certificate; requires OpenSSL."""
import argparse, ipaddress, json, os, re, secrets, subprocess
from pathlib import Path

def main():
    p=argparse.ArgumentParser();p.add_argument('--ip',required=True);p.add_argument('--nodes',nargs='+',required=True);p.add_argument('--out',required=True);a=p.parse_args();ip=ipaddress.IPv4Address(a.ip)
    if not ip.is_private or ip.is_unspecified or ip.is_loopback: p.error('use a private LAN IPv4 address')
    if len(set(a.nodes))!=len(a.nodes) or any(not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',n) for n in a.nodes): p.error('unique simple node IDs required')
    old=os.umask(0o077)
    try:
        out=Path(a.out).resolve();out.mkdir(mode=0o700,parents=True,exist_ok=False); server=out/'coordinator';server.mkdir();workers=out/'workers';workers.mkdir()
        def ssl(*args): subprocess.run(['openssl',*args],cwd=server,check=True,capture_output=True)
        ssl('req','-x509','-newkey','rsa:2048','-nodes','-days','30','-subj','/CN=Companion LAN Trial CA','-addext','basicConstraints=critical,CA:TRUE','-addext','keyUsage=critical,keyCertSign,cRLSign','-keyout','ca-key.pem','-out','ca.pem')
        ssl('req','-new','-newkey','rsa:2048','-nodes','-subj',f'/CN={ip}','-keyout','server-key.pem','-out','server.csr')
        (server/'ext.cnf').write_text(f'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:{ip}\n')
        ssl('x509','-req','-in','server.csr','-CA','ca.pem','-CAkey','ca-key.pem','-CAcreateserial','-days','30','-extfile','ext.cnf','-out','server.pem')
        tokens={n:secrets.token_urlsafe(32) for n in a.nodes};admin=secrets.token_urlsafe(32);read=secrets.token_urlsafe(32)
        (server/'nodes.json').write_text(json.dumps(tokens,indent=2));(server/'admin.json').write_text(json.dumps({'DC_TOKEN':admin,'DC_READ_TOKEN':read,'DC_NODE_TOKENS_FILE':str(server/'nodes.json'),'DC_CA_FILE':str(server/'ca.pem'),'DC_URL':f'https://{ip}:8765'},indent=2))
        for node,token in tokens.items():
            folder=workers/node;folder.mkdir();(folder/'ca.pem').write_bytes((server/'ca.pem').read_bytes());(folder/'worker.json').write_text(json.dumps({'DC_NODE_ID':node,'DC_WORKER_TOKEN':token,'DC_URL':f'https://{ip}:8765'},indent=2))
        print('Created',out,'; keep coordinator directory private, transfer only matching worker directory securely. Windows ACLs must be checked separately.')
    finally: os.umask(old)
if __name__=='__main__':main()
