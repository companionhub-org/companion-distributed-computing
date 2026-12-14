import json, math, random, tempfile, threading, time, unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from distributed.api import Client, APIError, make_server
from distributed.compute import execute
from distributed.state import State

class ReviewState(unittest.TestCase):
    def setUp(self):
        self.t=100.; self.s=State(':memory:',clock=lambda:self.t,lease=3,max_jobs=2,max_tasks=60,max_nodes=3,target_seconds=.1)
        self.addCleanup(self.s.db.close)
        self.s.register('a','a',2,2,0); self.s.register('b','b',2,2,0)
    def complete(self,node,task):
        self.t+=.1
        return self.s.complete(node,task['id'],task['token'],execute(task['kind'],task['args']))
    def test_concurrent_idempotency(self):
        with ThreadPoolExecutor(8) as pool:
            ids=list(pool.map(lambda _:self.s.submit('primes',100,10,request_id='same'),range(20)))
        self.assertEqual(len(set(ids)),1)
        self.assertEqual(self.s.db.execute('SELECT count(*) FROM tasks').fetchone()[0],10)
        with self.assertRaises(ValueError):self.s.submit('primes',200,10,request_id='same')
    def test_admission_limits(self):
        self.s.submit('primes',100,2)
        with self.assertRaises(ValueError):self.s.submit('primes',100,5)
        self.s.submit('primes',100,10)
        with self.assertRaises(ValueError):self.s.submit('primes',1,1)
        self.s.register('c','c',1,1,0)
        with self.assertRaises(ValueError):self.s.register('d','d',1,1,0)
    def test_prune_preserves_active_and_removes_keys(self):
        j=self.s.submit('primes',100,100,request_id='old'); self.complete('a',self.s.claim('a',1)[0]); self.t+=10
        active=self.s.submit('integral',100,100); self.s.claim('b',1)
        self.assertEqual(self.s.prune(self.t-4)['jobs'],1)
        self.assertEqual(self.s.snapshot(active)['jobs'][0]['state'],'running')
        self.assertNotEqual(self.s.submit('primes',100,100,request_id='old'),j)
        self.assertTrue(self.s.audit()['ok'])
    def test_audit_detects_overlap(self):
        j=self.s.submit('primes',100,50)
        self.assertTrue(self.s.audit()['ok'])
        with self.s.db:self.s.db.execute('UPDATE tasks SET args=? WHERE id=?',(json.dumps({'start':40,'end':100,'size':100}),j+':1'))
        self.assertFalse(self.s.audit()['ok'])
    def test_malformed_heartbeat_rolls_back(self):
        self.s.submit('primes',100,50); task=self.s.claim('a',1)[0]; self.t+=1
        with self.assertRaises(ValueError):self.s.heartbeat('a',[{'id':task['id'],'token':task['token']},None])
        self.t+=2.1; self.s.maintenance()
        self.assertEqual(self.s.complete('a',task['id'],task['token'],15),'stale')
    def test_maintenance_without_snapshot(self):
        self.s.submit('primes',100,100); t=self.s.claim('a',1)[0]; self.t+=4; self.s.maintenance()
        self.assertEqual(self.s.db.execute('SELECT state FROM tasks WHERE id=?',(t['id'],)).fetchone()[0],'queued')
    def test_fixed_never_splits(self):
        self.s.policy='fixed';j=self.s.submit('integral',1000,250)
        with self.s.db:self.s.db.execute('INSERT INTO rates VALUES(?,?,?,?)',('a','integral',1,3))
        t=self.s.claim('a',1)[0];self.assertEqual(t['args']['end']-t['args']['start'],250)
    def test_randomized_state_sequences(self):
        rng=random.Random(8731)
        for kind in ('primes','integral','montecarlo'):
            for _ in range(8):
                s=State(':memory:',clock=lambda:self.t,lease=3,attempts=8,target_seconds=.1)
                try:
                    for n in ('a','b'):s.register(n,n,1,1,0)
                    size=rng.randint(500,2000);j=s.submit(kind,size,rng.randint(50,200));count=0
                    while s.snapshot(j)['jobs'][0]['state']=='running':
                        count+=1;self.assertLess(count,500)
                        n=rng.choice(['a','b']);ts=s.claim(n,1)
                        if not ts:self.t+=3.1;continue
                        t=ts[0];self.t+=rng.choice([.05,.2,.8])
                        if rng.random()<.12:self.t+=3.1;s.maintenance();continue
                        v=execute(kind,t['args']);self.assertEqual(s.complete(n,t['id'],t['token'],v),'accepted')
                        self.assertEqual(s.complete(n,t['id'],t['token'],v),'duplicate')
                        self.assertTrue(s.audit()['ok'])
                    result=s.snapshot(j)['jobs'][0]['result'];expected=execute(kind,{'start':0,'end':size,'size':size})
                    if kind=='montecarlo':expected=4*expected/size
                    self.assertAlmostEqual(result,expected,places=12)
                finally:s.db.close()

class ReviewAPI(unittest.TestCase):
    def setUp(self):
        self.s=State(':memory:',lease=.25)
        self.server=make_server(self.s,'127.0.0.1',0,'admin',worker_token='worker',read_token='reader')
        self.thread=threading.Thread(target=self.server.serve_forever,kwargs={'poll_interval':.05});self.thread.start()
        self.url=f'http://127.0.0.1:{self.server.server_port}'
        self.admin=Client(self.url,'admin');self.worker=Client(self.url,'worker');self.reader=Client(self.url,'reader')
    def tearDown(self):self.server.shutdown();self.thread.join();self.server.server_close();self.s.db.close()
    def test_role_matrix(self):
        for c in (self.worker,self.reader):
            for p in ('/api/submit','/api/cancel','/api/prune','/api/audit'):
                with self.assertRaisesRegex(APIError,'403'):c.call(p,{} if p!='/api/audit' else None)
        with self.assertRaisesRegex(APIError,'403'):self.reader.call('/api/register',{})
        with self.assertRaisesRegex(APIError,'403'):self.worker.call('/api/status')
        self.assertEqual(self.reader.call('/api/status')['jobs'],[])
        self.worker.call('/api/register',dict(node='x',name='x',slots=1,cpus=1,memory_mb=0))
        self.assertTrue(self.admin.call('/api/audit')['ok'])
    def test_idle_lease_expires(self):
        self.admin.call('/api/submit',dict(kind='primes',size=10,chunk=10));self.worker.call('/api/register',dict(node='x',name='x',slots=1,cpus=1,memory_mb=0));t=self.worker.call('/api/claim',dict(node='x',count=1))['tasks'][0]
        time.sleep(.6)
        with self.s.lock:self.assertEqual(self.s.db.execute('SELECT state FROM tasks WHERE id=?',(t['id'],)).fetchone()[0],'queued')
    def test_content_type_and_nonfinite(self):
        for content,body,code in [('text/plain',b'{}',415),('application/json',b'{"size":NaN}',400)]:
            req=Request(self.url+'/api/submit',data=body,headers={'Authorization':'Bearer admin','Content-Type':content})
            with self.assertRaises(HTTPError) as e:urlopen(req,timeout=2)
            self.assertEqual(e.exception.code,code);e.exception.close()
    def test_local_host_check(self):
        req=Request(self.url+'/api/status',headers={'Host':'unexpected.example','Authorization':'Bearer admin'})
        with self.assertRaises(HTTPError) as e:urlopen(req,timeout=2)
        self.assertEqual(e.exception.code,400);e.exception.close()
    def test_insecure_nonloopback_rejected(self):
        with self.assertRaises(ValueError):make_server(self.s,'0.0.0.0',0,'secret')
    def test_role_collision_rejected(self):
        with self.assertRaises(ValueError):make_server(self.s,'127.0.0.1',0,'x',worker_token='x')

class BackupTests(unittest.TestCase):
    def test_online_backup_restore(self):
        from distributed.backup import backup
        with tempfile.TemporaryDirectory() as tmp:
            source=Path(tmp)/'live.db';dest=Path(tmp)/'snapshot.db';s=State(source)
            try:
                j=s.submit('primes',100,50);s.register('a','a',1,1,0);t=s.claim('a',1)[0]
                self.assertTrue(backup(source,dest)['ok'])
                with self.assertRaises(FileExistsError):backup(source,dest)
                restored=State(dest)
                try:
                    self.assertTrue(restored.audit()['ok']);self.assertEqual(restored.snapshot(j)['jobs'][0]['counts'],{'leased':1,'queued':1})
                    self.assertEqual(restored.complete('a',t['id'],t['token'],execute(t['kind'],t['args'])),'accepted')
                finally:restored.db.close()
            finally:s.db.close()
    def test_page_redacts_attempt_token(self):
        s=State(':memory:')
        try:
            j=s.submit('primes',100,10);s.register('a','a',1,1,0);s.claim('a',1)
            p=s.task_page(j,0,2);self.assertEqual(p['total'],10);self.assertEqual(len(p['tasks']),2)
            self.assertNotIn('token',p['tasks'][0]);self.assertEqual(s.task_page(j,2,2)['tasks'][0]['seq'],2)
            with self.assertRaises(ValueError):s.task_page(j,0,201)
        finally:s.db.close()
