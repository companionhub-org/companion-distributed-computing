import math, tempfile, unittest, sqlite3, json
from pathlib import Path
from distributed.compute import execute, partition
from distributed.state import State

class AdaptiveTests(unittest.TestCase):
    def setUp(self):
        self.now=100.; self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'db'; self.s=State(self.path,lease=3,clock=lambda:self.now,target_seconds=.25)
        self.addCleanup(lambda:self.s.db.close())
        for n in ('a','b'): self.s.register(n,n,1,2,100)
    def done(self,n,t,seconds=1):
        self.now+=seconds
        return self.s.complete(n,t['id'],t['token'],execute(t['kind'],t['args']))
    def test_adaptive_split_coverage(self):
        jid=self.s.submit('integral',40000,10000)
        for _ in range(2): self.done('a',self.s.claim('a',1)[0])
        t=self.s.claim('a',1)[0]; self.assertLess(t['args']['end']-t['args']['start'],10000)
        self.done('a',t,.25)
        while (ts:=self.s.claim('a',1)): self.done('a',ts[0],.25)
        job=self.s.snapshot(jid)['jobs'][0]; self.assertEqual(job['state'],'done'); self.assertAlmostEqual(job['result'],math.pi,places=8)
        ranges=sorted((a['start'],a['end']) for (raw,) in self.s.db.execute('SELECT args FROM tasks WHERE job=?',(jid,)) for a in [json.loads(raw)])
        self.assertEqual(ranges[0][0],0); self.assertEqual(ranges[-1][1],40000)
        self.assertTrue(all(a[1]==b[0] for a,b in zip(ranges,ranges[1:])))
        self.assertGreater(self.s.snapshot()['nodes'][-1]['slots'],0)
    def test_priority_and_rotation(self):
        low=self.s.submit('integral',100,10,-1); self.now+=.01
        a=self.s.submit('integral',100,10,2); self.now+=.01
        b=self.s.submit('integral',100,10,2)
        t=self.s.claim('a',1)[0]; self.assertTrue(t['id'].startswith(a)); self.done('a',t)
        t=self.s.claim('a',1)[0]; self.assertTrue(t['id'].startswith(b)); self.assertNotEqual(low,a)
    def test_cancel_fences_running_attempt(self):
        jid=self.s.submit('primes',100,50); t=self.s.claim('a',1)[0]
        self.assertEqual(self.s.cancel(jid),'cancelled'); self.assertEqual(self.s.cancel(jid),'cancelled')
        self.assertEqual(self.done('a',t),'stale'); self.assertEqual(self.s.claim('b',1),[])
        self.assertEqual(self.s.snapshot(jid)['jobs'][0]['counts'],{'cancelled':2})
    def test_montecarlo_partition_invariance(self):
        vals=[sum(execute('montecarlo',a) for a in partition('montecarlo',20000,c)) for c in (100,333,20000)]
        self.assertEqual(len(set(vals)),1); self.assertLess(abs(4*vals[0]/20000-math.pi),.05)
        jid=self.s.submit('montecarlo',20000,4000)
        while (ts:=self.s.claim('a',1)): self.done('a',ts[0],.1)
        self.assertEqual(self.s.snapshot(jid)['jobs'][0]['result'],4*vals[0]/20000)
    def test_fifo_ignores_priority_and_cost(self):
        self.s.policy='fifo'; a=self.s.submit('primes',100,25,-10); self.now+=.1; self.s.submit('primes',100,25,10)
        t=self.s.claim('a',1)[0]; self.assertEqual(t['id'],a+':0')
    def test_live_lease_survives_coordinator_restart(self):
        jid=self.s.submit('primes',100,100); t=self.s.claim('a',1)[0]; self.s.db.close()
        self.s=State(self.path,lease=3,clock=lambda:self.now); self.assertEqual(self.done('a',t),'accepted')
        self.assertEqual(self.s.snapshot(jid)['jobs'][0]['result'],25)
    def test_retry_not_split(self):
        jid=self.s.submit('integral',10000,10000); t=self.s.claim('a',1)[0]; self.now+=4
        self.s.db.execute('INSERT INTO rates VALUES(?,?,?,?)',('b','integral',1,3)); self.s.db.commit()
        again=self.s.claim('b',1)[0]; self.assertEqual(again['args'],t['args']); self.assertEqual(again['id'],t['id'])
    def test_priority_validation(self):
        for priority in (True,11,-11,'1'):
            with self.assertRaises(ValueError): self.s.submit('primes',100,25,priority)
    def test_migration(self):
        old=Path(self.tmp.name)/'old'; db=sqlite3.connect(old)
        db.executescript('''CREATE TABLE jobs(id TEXT PRIMARY KEY,kind TEXT,size INTEGER,chunk INTEGER,created REAL,finished REAL,state TEXT,result TEXT);
        CREATE TABLE tasks(id TEXT PRIMARY KEY,job TEXT REFERENCES jobs(id),seq INTEGER,args TEXT,state TEXT,worker TEXT,token TEXT,deadline REAL,attempts INTEGER DEFAULT 0,result TEXT,error TEXT);
        CREATE TABLE nodes(id TEXT PRIMARY KEY,name TEXT,slots INTEGER,cpus INTEGER,memory_mb INTEGER,last_seen REAL,completed INTEGER DEFAULT 0);
        INSERT INTO jobs VALUES('old','primes',100,100,0,NULL,'running',NULL);
        INSERT INTO tasks(id,job,seq,args,state) VALUES('old:0','old',0,'{"start":0,"end":100,"size":100}','queued');''');db.close()
        s=State(old,clock=lambda:self.now)
        try:
            s.register('x','x',1,1,0); t=s.claim('x',1)[0]; self.assertEqual(s.complete('x',t['id'],t['token'],25),'accepted'); self.assertEqual(s.snapshot('old')['jobs'][0]['result'],25)
        finally:s.db.close()
