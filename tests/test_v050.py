import json, os, random, sqlite3, sys, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from distributed.compute import execute_reference, execute, partition, aggregate, diffusion_trial, mix64, KERNELS
from distributed.state import State
try:
    import numpy
    from distributed.vector import execute_vector
except ImportError:
    numpy=None

class VectorTests(unittest.TestCase):
    @unittest.skipIf(numpy is None,'optional NumPy unavailable')
    def test_exact_varied_ranges(self):
        for k in ('stockout','stockout_mid','stockout_buffer'):
            for a,n in [(0,1),(13,17),(4090,4102),(99999000,100000000),(9,8199)]:
                args=dict(start=a,end=n,size=n)
                self.assertEqual(execute_reference(k,args),execute_vector(k,args))
    @unittest.skipIf(numpy is None,'optional NumPy unavailable')
    def test_backend_and_partition(self):
        with patch.dict(os.environ,{'DC_NUMERIC_BACKEND':'numpy'}):
            for k in ('stockout','stockout_mid','stockout_buffer'):
                self.assertEqual(sum(execute(k,p) for p in partition(k,12345,1200)),execute_reference(k,dict(start=0,end=12345,size=12345)))
    def test_seeded_independent_reference(self):
        for i in range(100):
            seed=(mix64(2*i)&mix64(2*i+1))|(mix64((1<<63)+2*i)&mix64((1<<63)+2*i+1))
            x=[bool(seed&(1<<j)) for j in range(32)]
            for _ in range(12):
                y=[x[j] or sum(x[(j+d)%32] for d in (-2,-1,1,2))>=2 for j in range(32)]
                if y==x: break
                x=y
            self.assertEqual(sum(x),diffusion_trial(i,2,True))
            self.assertGreaterEqual(sum(x),diffusion_trial(i,2))
    def test_dominance(self):
        a=dict(start=0,end=2000,size=2000)
        self.assertGreaterEqual(execute_reference('stockout',a),execute_reference('stockout_mid',a))
        self.assertGreaterEqual(execute_reference('stockout_mid',a),execute_reference('stockout_buffer',a))

class AtomicTests(unittest.TestCase):
    def test_exchange_rollback(self):
        s=State(':memory:',policy='fixed');self.addCleanup(s.db.close);s.register('a','a',2,2,0,list(KERNELS));jid=s.submit('primes',100,50);t=s.claim('a',1)[0]
        data=dict(task_id=t['id'],token=t['token'],result=execute_reference(t['kind'],t['args']))
        with patch.object(s,'claim',side_effect=sqlite3.OperationalError('injected error')):
            with self.assertRaises(sqlite3.OperationalError):s.exchange('a',[data],1)
        self.assertEqual(s.snapshot(jid)['jobs'][0]['counts'],{'leased':1,'queued':1})
        self.assertEqual(s.exchange('a',[data],1)['statuses'],['accepted']);self.assertTrue(s.audit()['ok'])
    def test_contributions(self):
        s=State(':memory:');self.addCleanup(s.db.close);s.register('a','a',1,1,0,list(KERNELS));s.submit('stockout_mid',10,10);t=s.claim('a',1)[0];s.complete('a',t['id'],t['token'],execute_reference(t['kind'],t['args']),cpu_seconds=.1)
        self.assertEqual(s.contributions()['rows'],[dict(node_id='a',kind='stockout_mid',parts=1,items=10,cpu_seconds=.1)])
    def test_invite_config_rejects_environment_injection(self):
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'examples'));from lan_launch import load_config
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'worker.json';cfg=dict(DC_NODE_ID='a',DC_WORKER_TOKEN='a'*40,DC_URL='https://192.168.1.10:8765');p.write_text(json.dumps(cfg));self.assertEqual(load_config(p),cfg)
            p.write_text(json.dumps(dict(cfg,PYTHONPATH='/tmp/evil')))
            with self.assertRaises(ValueError):load_config(p)

class DashboardTests(unittest.TestCase):
    def test_contribution_role_and_dashboard_serving(self):
        import threading, urllib.request
        from distributed.api import Client,make_server,APIError
        s=State(':memory:');self.addCleanup(s.db.close);server=make_server(s,'127.0.0.1',0,'admin',worker_token='worker',read_token='reader');t=threading.Thread(target=server.serve_forever);t.start()
        try:
            url=f'http://127.0.0.1:{server.server_port}'
            with urllib.request.urlopen(url,timeout=3) as r:
                page=r.read().decode();self.assertIn('v0.5.0',page);self.assertIn('/api/contributions',page);self.assertEqual(r.headers['Cache-Control'],'no-store')
            self.assertEqual(Client(url,'reader').call('/api/contributions')['rows'],[])
            with self.assertRaisesRegex(APIError,'403'):Client(url,'worker').call('/api/contributions')
        finally:server.shutdown();t.join();server.server_close()
