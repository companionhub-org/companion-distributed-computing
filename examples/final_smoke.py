"""Execute research program on one local multi-process cluster, plus optional TLS smoke."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from home_bench import loopback
from research_program import run
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--out',required=True);p.add_argument('--size',type=int,default=20000);a=p.parse_args()
    with loopback(3) as (c,ids):
        result=run(c,a.size,5000);result['topology']='one host, three worker processes; loopback HTTP';result['audit']=c.call('/api/audit');assert result['audit']['ok']
    with Path(a.out).open('x') as f:json.dump(result,f,indent=2)
