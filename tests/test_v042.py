import math, tempfile, unittest, threading
from pathlib import Path
from distributed.compute import execute,partition,aggregate,KERNELS,diffusion_trial,mix64
from distributed.state import State
from distributed.api import Client,make_server,APIError

class Workloads(unittest.TestCase):
    def test_partition_and_dominance(self):
        n=300
        vals={k:sum(execute(k,p) for p in partition(k,n,17)) for k in ('stockout','stockout_buffer','diffusion','diffusion_strict')}
        for k,v in vals.items(): self.assertEqual(v,execute(k,dict(start=0,end=n,size=n)))
        self.assertLessEqual(vals['stockout_buffer'],vals['stockout'])
        self.assertLessEqual(vals['diffusion_strict'],vals['diffusion'])
    def test_diffusion_against_independent_reference(self):
        for i in range(100):
            for threshold in (2,3):
                seed=mix64(2*i)&mix64(2*i+1)
                x=[bool(seed & (1<<j)) for j in range(32)]
                for _ in range(12):
                    y=[x[j] or sum(x[(j+d)%32] for d in (-2,-1,1,2))>=threshold for j in range(32)]
                    if y==x:break
                    x=y
                self.assertEqual(sum(x),diffusion_trial(i,threshold))

class Exchange(unittest.TestCase):
    def setUp(self):
        self.t=100.;self.s=State(':memory:',lease=3,clock=lambda:self.t,policy='guided')
        for n in ('a','b'):self.s.register(n,n,2,4,0,list(KERNELS))
    def tearDown(self):self.s.db.close()
    def result(self,t,**kwargs):return dict(task_id=t['id'],token=t['token'],result=execute(t['kind'],t['args']),**kwargs)
    def test_exchange_replay_fencing_and_slot_cap(self):
        j=self.s.submit('primes',200,50);a,b=self.s.exchange('a',[],128)['tasks'];d=self.result(a)
        first=self.s.exchange('a',[d],128);self.assertEqual(first['statuses'],['accepted']);self.assertEqual(len(first['tasks']),1)
        replay=self.s.exchange('a',[d],128);self.assertEqual(replay['statuses'],['duplicate']);self.assertEqual(replay['tasks'],[])
        self.assertEqual(self.s.exchange('b',[self.result(b)],0)['statuses'],['stale'])
        self.t+=4;c=self.s.exchange('b',[],2)['tasks'];self.assertTrue(c)
        self.assertEqual(self.s.exchange('a',[self.result(b)],0)['statuses'],['stale'])
        self.assertTrue(self.s.audit()['ok'])
    def test_bad_result_retry_and_good_result_same_batch(self):
        self.s.submit('primes',100,50);a,b=self.s.claim('a',2);bad=self.result(a);bad['result']=9999
        reply=self.s.exchange('a',[bad,self.result(b)],1);self.assertEqual(reply['statuses'],['retry','accepted']);self.assertEqual(len(reply['tasks']),1);self.assertTrue(self.s.audit()['ok'])
    def test_malformed_envelope_has_no_side_effect(self):
        j=self.s.submit('primes',100,50);a=self.s.claim('a',1)[0]
        with self.assertRaises(ValueError):self.s.exchange('a',[self.result(a),{'node':'b'}],0)
        self.assertEqual(self.s.snapshot(j)['jobs'][0]['counts'],{'leased':1,'queued':1})
    def test_legacy_capability_fence(self):
        self.s.register('old','old',1,1,0);j=self.s.submit('diffusion',100,20)
        self.assertEqual(self.s.claim('old',1),[])
        while tasks:=self.s.claim('a',2):self.s.exchange('a',[self.result(t) for t in tasks],0)
        self.assertAlmostEqual(self.s.snapshot(j)['jobs'][0]['result'],aggregate('diffusion',100,[execute('diffusion',dict(start=0,end=100,size=100))]))
        self.assertTrue(self.s.audit()['ok'])
    def test_guided_split_only_tail(self):
        self.s.db.execute("INSERT INTO rates VALUES('a','primes',1,3)");self.s.db.commit()
        j=self.s.submit('primes',600,100)
        first=self.s.claim('a',2);self.assertEqual([t['args']['end']-t['args']['start'] for t in first],[100,100])
        self.s.exchange('a',[self.result(t) for t in first],0)
        self.s.db.execute("UPDATE rates SET rate=1 WHERE node='a' AND kind='primes'");self.s.db.commit()
        second=self.s.claim('a',2);self.assertEqual(second[0]['args']['end']-second[0]['args']['start'],100);self.assertLess(second[1]['args']['end']-second[1]['args']['start'],100)
        self.assertTrue(self.s.audit()['ok'])
    def test_exchange_authentication(self):
        server=make_server(self.s,'127.0.0.1',0,'admin',read_token='reader',node_tokens={'a':'a'*40,'b':'b'*40});thread=threading.Thread(target=server.serve_forever);thread.start()
        try:
            c=Client(f'http://127.0.0.1:{server.server_port}','b'*40)
            with self.assertRaisesRegex(APIError,'403'):c.call('/api/exchange',dict(node='a',count=0,completions=[]))
            self.assertEqual(c.call('/api/exchange',dict(node='b',count=0,completions=[])),{'statuses':[],'tasks':[]})
        finally:server.shutdown();thread.join();server.server_close()
    def test_restart_with_leases_and_new_kernel(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/'test.db';s=State(path,lease=3,clock=lambda:self.t);s.register('a','a',1,1,0,list(KERNELS));j=s.submit('diffusion',10,10);old=s.claim('a',1)[0];s.db.close();self.t+=4
            s=State(path,lease=3,clock=lambda:self.t)
            try:
                new=s.exchange('a',[],1)['tasks'][0];self.assertNotEqual(new['token'],old['token']);self.assertEqual(s.exchange('a',[self.result(old)],0)['statuses'],['stale']);self.assertEqual(s.exchange('a',[self.result(new)],0)['statuses'],['accepted']);self.assertTrue(s.audit()['ok'])
            finally:s.db.close()

class OfflineEnrollment(unittest.TestCase):
    def test_revoke_preserves_other_tokens_and_refuses_last(self):
        import sys,json,socket
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'examples'))
        from revoke_node import revoke
        with tempfile.TemporaryDirectory() as td:
            folder=Path(td)
            with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
            (folder/'admin.json').write_text(json.dumps({'DC_URL':f'https://127.0.0.1:{port}'}))
            (folder/'nodes.json').write_text(json.dumps({'a':'a'*40,'b':'b'*40}))
            self.assertEqual(revoke(folder,'a'),'a')
            self.assertEqual(json.loads((folder/'nodes.json').read_text()),{'b':'b'*40})
            with self.assertRaises(ValueError):revoke(folder,'b')
            with self.assertRaises(ValueError):revoke(folder,'a')
    def test_revoke_refuses_reachable_coordinator(self):
        import sys,json,socket
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'examples'))
        from revoke_node import revoke
        with tempfile.TemporaryDirectory() as td,socket.socket() as sock:
            folder=Path(td);sock.bind(('127.0.0.1',0));sock.listen(1);port=sock.getsockname()[1]
            (folder/'admin.json').write_text(json.dumps({'DC_URL':f'https://127.0.0.1:{port}'}))
            (folder/'nodes.json').write_text(json.dumps({'a':'a'*40,'b':'b'*40}))
            with self.assertRaises(RuntimeError):revoke(folder,'a')
            self.assertEqual(len(json.loads((folder/'nodes.json').read_text())),2)
