"""Retained local SQLite evidence + optional operator-attested pseudonymous usage ledger."""
import argparse,json,sqlite3
from contextlib import closing
from pathlib import Path

def report(db,ledger=None):
    with closing(sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro',uri=True)) as c, c:
        c.row_factory=sqlite3.Row;c.execute('BEGIN')
        def one(sql):return c.execute(sql).fetchone()[0]
        result=dict(retained_registered_node_ids=one('SELECT count(*) FROM nodes'),retained_completed_jobs=one("SELECT count(*) FROM jobs WHERE state='done'"),retained_completed_tasks=one("SELECT count(*) FROM tasks WHERE state='done'"),retained_stockout_simulated_months=one("SELECT coalesce(sum(size),0) FROM jobs WHERE state='done' AND kind='stockout'"),retained_montecarlo_points=one("SELECT coalesce(sum(size),0) FROM jobs WHERE state='done' AND kind='montecarlo'"),retained_accepted_task_cpu_seconds=one("SELECT coalesce(sum(cpu_seconds),0) FROM tasks WHERE state='done'"),retained_accepted_tasks_with_cpu=one("SELECT count(cpu_seconds) FROM tasks WHERE state='done'"))
        result['retained_by_node']=[dict(r) for r in c.execute("""SELECT worker AS node_id,j.kind,count(*) AS accepted_parts,sum(t.work_items) AS items,sum(t.cpu_seconds) AS accepted_cpu_seconds FROM tasks t JOIN jobs j ON t.job=j.id WHERE t.state='done' GROUP BY worker,j.kind ORDER BY worker,j.kind""")]
        result['retained_completed_items_by_kernel']={r['kind']:r['items'] for r in c.execute("SELECT kind,sum(size) AS items FROM jobs WHERE state='done' GROUP BY kind")}
    result.update(unique_opt_in_users=None,unique_opt_in_operators=None,attested_physical_devices=None,attested_independent_installations=None,verified_contributors=None)
    if ledger:
        entries=[json.loads(x) for x in Path(ledger).read_text().splitlines() if x.strip()];approved=[x for x in entries if x.get('consent') is True and x.get('verified') is True];
        mapping={'user':'unique_opt_in_users','operator':'unique_opt_in_operators','physical_device':'attested_physical_devices','installation':'attested_independent_installations','contributor':'verified_contributors'}
        for role,key in mapping.items():result[key]=len({x['id'] for x in approved if x.get('kind')==role and isinstance(x.get('id'),str) and x['id']})
    result['limitations']='Database retention only; pruning removes history. Accepted-task CPU excludes failed attempts, coordinator, idle and missing measurements. Node IDs are not people or proof of hardware. Opt-in ledger is manually verified, not automatic telemetry; counts are lower bounds.'
    return result
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--db',required=True);p.add_argument('--ledger');a=p.parse_args();print(json.dumps(report(a.db,a.ledger),indent=2))
