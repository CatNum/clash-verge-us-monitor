from unittest.mock import patch
import unittest,socket
import monitor as m

class Tests(unittest.TestCase):
    def trial(self, delay, nodes, manual=False, change=False, target='A'):
        self.seen=[]
        self.picks=[]
        def fake(path,target=None,probe=False):
            if path == m.proxy(m.PARENT):
                return {'now':'manual' if manual or (change and self.seen) else m.AUTO}
            assert path == m.proxy(m.AUTO)
            if target:
                self.picks.append(target)
                return
            return dict(now=self.picks[-1] if self.picks else 'A',all=['A',*nodes],
                        type='Fallback',testUrl=m.URL)
        def test(n):
            if n==m.AUTO:return delay
            self.seen.append(n)
            if nodes[n]==-1:raise socket.timeout()
            return nodes[n]
        with patch.object(m,'api',fake),patch.object(m,'test',test):
            return m.check('slow_connect',target)['state']
    def test_boundary(self):
        for delay in (170,251,299,300):
            self.assertEqual(self.trial(delay,{'B':100}),'ok')
            self.assertFalse(self.seen)
    def test_over(self):
        self.assertEqual(self.trial(301,{'B':250,'C':251,'2倍率-D':120}),'switched')
        self.assertEqual(self.picks,['B'])
        self.assertNotIn('2倍率-D',self.seen)
    def test_full_tier(self):
        nodes={str(i):221 for i in range(55)}
        nodes.update({'Slow':972,'2倍率-D':120,'Fast':182})
        self.trial(972,nodes)
        self.assertEqual(self.picks,['Fast'])
        self.assertEqual(len(self.seen),57)
    def test_failover(self):
        self.trial(None,{'10倍率-X':98,'B':None,'C':274,'2倍率-D':240,'2倍率-E':221,'5倍率-H':180})
        self.assertEqual(self.picks,['2倍率-E'])
        self.assertCountEqual(self.seen,['B','C','2倍率-D','2倍率-E'])
    def test_none(self):
        self.assertEqual(self.trial(301,{'B':None,'C':0,'2倍率-D':251,'5倍率-E':800}),'no_candidate')
        self.assertEqual(self.picks,[])
    def test_manual(self):
        self.assertEqual(self.trial(444,{},manual=True),'paused')
    def test_user_change(self):
        self.assertEqual(self.trial(350,{'B':200},change=True),'selection_changed')
        self.assertFalse(self.picks)
    def test_previous_node(self):
        self.assertEqual(self.trial(350,{'B':200},target='C'),'selection_changed')
        self.assertFalse(self.picks)
    def test_stalled_candidate(self):
        self.assertEqual(self.trial(350,{'B':-1,'C':148}),'switched')
        self.assertEqual(self.picks,['C'])
    def test_pair(self):
        for delay in (0.17,0.30,0.301,0.9):
            e=m.Events()
            self.assertIsNone(e.receive('Auth success from 127.0.0.1:4321 -> ',0))
            msg='[TCP] 127.0.0.1:4321 --> example.org:443 match Match using '+m.PARENT+'[A]'
            self.assertEqual(e.receive(msg,delay),('slow_connect','A') if delay>.30 else None)
    def test_other(self):
        e=m.Events()
        self.assertIsNone(e.receive('Auth success from 127.0.0.1:1 -> ',0))
        self.assertIsNone(e.receive('[TCP] 127.0.0.1:1 --> host:443 match Match using DIRECT',1))
        self.assertIsNone(e.receive('[TCP] dial DIRECT (match Match/) a --> b error: timeout',1))
        self.assertEqual(e.receive('[TCP] dial '+m.PARENT+' (match Match/) a --> b error: timeout',1),('dial_failed',None))
if __name__ == "__main__":
    unittest.main()
