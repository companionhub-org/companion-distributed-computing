"""Repeated worker process-group termination on one host; no physical failure claim."""
import argparse,json,math
from pathlib import Path
from qualification import remote

def main():
    p=argparse.ArgumentParser();p.add_argument('--repeats',type=int,default=3);p.add_argument('--output',default='evidence/failure-repeats.jsonl');a=p.parse_args()
    with Path(a.output).open('x') as f:
        for i in range(a.repeats):
            r=remote('stockout',100000,10000,2,fail=True); assert r['retries']>=1 and math.isclose(r['result'],.48642,abs_tol=1e-12); f.write(json.dumps(dict(repeat=i,**r))+'\n');f.flush();print(i,r['kill_request_to_retry_seconds'],r['kill_request_to_reassignment_seconds'],r['kill_to_job_done_seconds'],flush=True)
if __name__=='__main__':main()
