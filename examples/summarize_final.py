"""Summarize completed v0.5.0 raw files; all repetitions retained, no pooling across series."""
import argparse,collections,csv,json,statistics as st
from pathlib import Path

def summarize(folder):
    groups=collections.defaultdict(list)
    for p in sorted(folder.glob('*.jsonl')):
        if p.stem not in ('main','main-repeat','scale','control'): continue
        for line in p.read_text().splitlines():
            r=json.loads(line)
            if p.stem=='control':key=(p.stem,'precomputed-primes',r['parts'],1,r['mode'],r['slots'])
            elif r['type']=='trial':key=(p.stem,r['kind'],r['size'],r['chunk'],r['mode'],r['slots'])
            else:continue
            groups[key].append(r)
    out=[]
    for (series,kind,size,chunk,mode,slots),rows in sorted(groups.items()):
        times=[r['seconds'] for r in rows]
        def median(k):return st.median(r[k] for r in rows) if all(k in r for r in rows) else None
        out.append(dict(series=series,kind=kind,size=size,chunk=chunk,mode=mode,slots=slots,n=len(rows),median_s=st.median(times),min_s=min(times),max_s=max(times),cv=st.stdev(times)/st.mean(times) if len(times)>1 else None,throughput_items_s=median('throughput_items_s') if series!='control' else median('parts_per_s'),accepted_cpu_slot_fraction=median('slot_cpu_fraction'),worker_requests=median('worker_requests'),worker_json_body_bytes=median('worker_http_body_bytes'),status_rtt_s=median('status_rtt_median_s'),commits=median('commits'),retries=median('retries')))
    return out
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('folder');p.add_argument('--out',required=True);a=p.parse_args();rows=summarize(Path(a.folder))
    with Path(a.out).open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
