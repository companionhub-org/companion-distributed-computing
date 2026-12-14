import tempfile,threading,unittest
from pathlib import Path
from urllib.request import urlopen
from distributed.api import Client,make_server
from distributed.state import State

class ApiTests(unittest.TestCase):
    def test_http_roundtrip_and_auth(self):
        with tempfile.TemporaryDirectory() as tmp:
            state=State(Path(tmp)/'test.db')
            with make_server(state,'127.0.0.1',0,'test-token') as server:
                thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
                url=f'http://127.0.0.1:{server.server_port}'
                try:
                    with urlopen(url,timeout=3) as response:self.assertIn(b'Distributed Computing',response.read())
                    with self.assertRaisesRegex(RuntimeError,'401'):Client(url).call('/api/status')
                    c=Client(url,'test-token')
                    with self.assertRaisesRegex(RuntimeError,'400'):c.call('/api/submit',dict(kind='invalid',size=10,chunk=5))
                    jid=c.call('/api/submit',dict(kind='primes',size=10,chunk=10))['job']
                    c.call('/api/register',dict(node='x',name='x',slots=1,cpus=1,memory_mb=0))
                    task=c.call('/api/claim',dict(node='x',count=1))['tasks'][0]
                    self.assertEqual(c.call('/api/complete',dict(node='x',task_id=task['id'],token=task['token'],result=4))['status'],'accepted')
                    self.assertEqual(c.call('/api/status?job='+jid)['jobs'][0]['result'],4)
                finally:server.shutdown();thread.join();state.db.close()
