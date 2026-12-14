import threading, unittest, math
from distributed.api import Client, make_server, APIError
from distributed.state import State
from distributed.compute import execute, partition

class QualificationTests(unittest.TestCase):
    def setUp(self):
        self.s=State(':memory:',policy='fixed'); self.tokens={'a':'a'*40,'b':'b'*40}
        self.server=make_server(self.s,'127.0.0.1',0,'admin',read_token='reader',node_tokens=self.tokens)
        self.thread=threading.Thread(target=self.server.serve_forever); self.thread.start()
        self.url=f'http://127.0.0.1:{self.server.server_port}'
        self.a=Client(self.url,self.tokens['a']); self.b=Client(self.url,self.tokens['b']); self.admin=Client(self.url,'admin')
    def tearDown(self):
        self.server.shutdown(); self.thread.join(); self.server.server_close(); self.s.db.close()
    def register(self,c,n): return c.call('/api/register',dict(node=n,name=n,slots=1,cpus=1,memory_mb=0))
    def test_identity_bound_all_worker_routes(self):
        self.register(self.a,'a'); self.register(self.b,'b')
        self.admin.call('/api/submit',dict(kind='primes',size=10,chunk=10))
        t=self.a.call('/api/claim',dict(node='a',count=1))['tasks'][0]
        for route,data in [('register',dict(node='a',name='b',slots=1,cpus=1,memory_mb=0)),('claim',dict(node='a',count=1)),('heartbeat',dict(node='a',active=[{'id':t['id'],'token':t['token']} ])),('complete',dict(node='a',task_id=t['id'],token=t['token'],result=4))]:
            with self.assertRaisesRegex(APIError,'403'): self.b.call('/api/'+route,data)
        with self.assertRaisesRegex(APIError,'403'): self.admin.call('/api/claim',dict(node='a',count=1))
        self.assertEqual(self.a.call('/api/complete',dict(node='a',task_id=t['id'],token=t['token'],result=4,cpu_seconds=.1))['status'],'accepted')
    def test_metrics_admin_only(self):
        self.register(self.a,'a')
        with self.assertRaisesRegex(APIError,'403'): self.a.call('/api/metrics')
        self.assertEqual(self.admin.call('/api/metrics')['/api/register']['requests'],1)
    def test_plain_remote_rejected(self):
        with self.assertRaises(ValueError): Client('http://192.0.2.1:8765','secret')
    def test_weak_or_duplicate_node_secret(self):
        for nodes in ({'a':'short'},{'a':'x'*40,'b':'x'*40}):
            with self.assertRaises(ValueError): make_server(self.s,'127.0.0.1',0,'admin',node_tokens=nodes)
    def test_stockout_partition_and_aggregate(self):
        size=1000; expected=execute('stockout',dict(start=0,end=size,size=size)); self.assertTrue(0<expected<size)
        self.assertEqual(expected,sum(execute('stockout',p) for p in partition('stockout',size,73)))
        self.register(self.a,'a'); jid=self.admin.call('/api/submit',dict(kind='stockout',size=size,chunk=73))['job']
        while tasks:=self.a.call('/api/claim',dict(node='a',count=1))['tasks']:
            t=tasks[0]; self.a.call('/api/complete',dict(node='a',task_id=t['id'],token=t['token'],result=execute(t['kind'],t['args']),cpu_seconds=.01))
        self.assertEqual(self.admin.call('/api/status?job='+jid)['jobs'][0]['result'],expected/size)
        page=self.admin.call('/api/tasks?job='+jid); self.assertTrue(all(t['cpu_seconds']==.01 for t in page['tasks']))
    def test_reject_invalid_cpu(self):
        with self.assertRaises(ValueError): self.s.complete('a','x','x',cpu_seconds=-1)
    def test_posthoc_verification_detects_plausible_wrong_result(self):
        import sys
        from pathlib import Path
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'examples'))
        from verify import verify
        self.register(self.a,'a'); jid=self.admin.call('/api/submit',dict(kind='primes',size=10,chunk=10))['job']; t=self.a.call('/api/claim',dict(node='a',count=1))['tasks'][0]
        self.assertEqual(self.a.call('/api/complete',dict(node='a',task_id=t['id'],token=t['token'],result=3))['status'],'accepted')
        self.assertFalse(verify(self.admin,jid)['ok'])
