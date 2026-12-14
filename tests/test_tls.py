import os, shutil, subprocess, tempfile, threading, unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import URLError
from distributed.api import Client,make_server
from distributed.state import State

class TLSTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which('openssl'),'openssl unavailable for test certificate')
    def test_tls_validates_ca_and_hostname(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert,key=Path(tmp)/'cert.pem',Path(tmp)/'key.pem'
            subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=localhost','-addext','subjectAltName=DNS:localhost','-keyout',str(key),'-out',str(cert)],check=True,capture_output=True)
            state=State(':memory:')
            with make_server(state,'127.0.0.1',0,'secret',cert,key) as server:
                thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
                try:
                    url=f'https://localhost:{server.server_port}'
                    with patch.dict(os.environ,{'DC_CA_FILE':str(cert)}):
                        self.assertEqual(Client(url,'secret').call('/api/status')['policy'],'adaptive')
                        with self.assertRaises(URLError): Client(url.replace('localhost','127.0.0.1'),'secret').call('/api/status')
                        with self.assertRaisesRegex(RuntimeError,'401'): Client(url,'wrong').call('/api/status')
                finally: server.shutdown();thread.join();state.db.close()
