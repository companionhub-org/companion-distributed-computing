import os,sys,tempfile,unittest,threading,time
from pathlib import Path
from distributed.worker import validate_limits,resources,limit_child,work
from distributed.state import State
from distributed.api import Client,make_server

class LaunchTests(unittest.TestCase):
    def test_slots_bound(self):
        validate_limits(1)
        for n in (0,129,resources()[0]+1):
            with self.assertRaises(ValueError):validate_limits(n)
    def test_memory_limit_validation(self):
        with self.assertRaises(ValueError):validate_limits(1,64)
        with self.assertRaises(ValueError):validate_limits(1,-1)
        if sys.platform.startswith('linux'):validate_limits(1,256)
        else:
            with self.assertRaises(ValueError):validate_limits(1,256)
    def test_linux_child_address_limit(self):
        if not sys.platform.startswith('linux'):self.skipTest('Linux only')
        import subprocess,json
        cmd='from distributed.worker import limit_child; import resource,json; limit_child(256); print(json.dumps(resource.getrlimit(resource.RLIMIT_AS)))'
        self.assertEqual(json.loads(subprocess.check_output([sys.executable,'-c',cmd])),[256*2**20]*2)
    def test_stop_marker_prevents_registration(self):
        class NoClient:
            def call(self,*a,**kw):raise AssertionError('must not call network when already stopped')
        with tempfile.TemporaryDirectory() as td:
            marker=Path(td)/'stop';marker.touch();work(NoClient(),'test',1,stop_file=marker)
    def test_stats_counts_are_not_people(self):
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'examples'))
        from cluster_stats import report
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'db';s=State(p);s.register('n','node',1,1,0);s.db.close();r=report(p)
            self.assertEqual(r['retained_registered_node_ids'],1);self.assertIsNone(r['unique_opt_in_users'])
