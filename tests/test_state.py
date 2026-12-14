import math,tempfile,unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from distributed.compute import execute,partition
from distributed.state import State

class StateTests(unittest.TestCase):
    def setUp(self):
        self.t=100.; self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'state.db'; self.s=State(self.path,lease=3,attempts=2,clock=lambda:self.t)
        self.addCleanup(lambda:self.s.db.close())
        for n in ('a','b'): self.s.register(n,n,2,4,100)
    def finish(self,n,t): return self.s.complete(n,t['id'],t['token'],execute(t['kind'],t['args']))
    def job(self,jid): return self.s.snapshot(jid)['jobs'][0]
    def test_correct_result_and_duplicate(self):
        jid=self.s.submit('primes',100,25); a=self.s.claim('a',2); b=self.s.claim('b',2)
        self.assertEqual(len(a+b),4)
        for n,t in [('a',x) for x in a]+[('b',x) for x in b]: self.assertEqual(self.finish(n,t),'accepted')
        self.assertEqual(self.finish('a',a[0]),'duplicate'); self.assertEqual(self.job(jid)['result'],25)
    def test_lease_fencing_and_recovery(self):
        jid=self.s.submit('primes',100,100); a=self.s.claim('a',1)[0]; self.t+=4; b=self.s.claim('b',1)[0]
        self.assertEqual(a['id'],b['id']); self.assertNotEqual(a['token'],b['token'])
        self.assertEqual(self.finish('a',a),'stale'); self.assertEqual(self.finish('b',b),'accepted'); self.assertEqual(self.job(jid)['retries'],1)
    def test_heartbeat_and_slots(self):
        self.s.submit('primes',100,25); a=self.s.claim('a',128)
        self.assertEqual(len(a),2); self.assertEqual(self.s.claim('a',1),[]); self.t+=2
        self.assertEqual(len(self.s.heartbeat('a',[{'id':t['id'],'token':t['token']} for t in a])),2)
        self.t+=2; self.assertEqual(self.finish('a',a[0]),'accepted')
    def test_retry_exhaustion(self):
        jid=self.s.submit('primes',100,50); self.s.claim('a',1); self.t+=4; b=self.s.claim('b',1)[0]; self.t+=4
        self.assertEqual(self.job(jid)['state'],'failed'); self.assertEqual(self.finish('b',b),'stale')
    def test_restart(self):
        jid=self.s.submit('primes',100,50); self.finish('a',self.s.claim('a',1)[0]); self.s.db.close()
        self.s=State(self.path,lease=3,attempts=2,clock=lambda:self.t); self.finish('b',self.s.claim('b',1)[0]); self.assertEqual(self.job(jid)['result'],25)
    def test_invalid_results(self):
        self.s.submit('primes',100,100); a=self.s.claim('a',1)[0]
        with self.assertRaises(ValueError): self.s.complete('a',a['id'],a['token'],-1)
        self.assertEqual(self.finish('a',a),'accepted')
    def test_kernel_integral_and_validation(self):
        self.assertAlmostEqual(math.fsum(execute('integral',x) for x in partition('integral',10000,1000)),math.pi,places=7)
        for args in [('bad',10,2),('primes',0,1),('primes',True,1),('primes',10001,1)]:
            with self.assertRaises(ValueError): partition(*args)
    def test_concurrent_claims(self):
        self.s.submit('primes',100,25)
        with ThreadPoolExecutor(2) as pool: results=list(pool.map(lambda n:self.s.claim(n,2),['a','b']))
        self.assertEqual(len({t['id'] for group in results for t in group}),4)
if __name__=='__main__': unittest.main()
