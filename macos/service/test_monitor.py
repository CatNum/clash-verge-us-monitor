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
        def test(n, url=None):
            if n==m.AUTO:return delay
            self.seen.append(n)
            if nodes[n]==-1:raise socket.timeout()
            return nodes[n]
        with patch.object(m,'api',fake),patch.object(m,'test',test):
            return m.check('slow_connect',target)['state']
    def test_boundary(self):
        for delay in (170,300,301,499,500):
            self.assertEqual(self.trial(delay,{'B':100}),'ok')
            self.assertFalse(self.seen)
    def test_over(self):
        self.assertEqual(self.trial(501,{'B':500,'C':501,'2倍率-D':120}),'switched')
        self.assertEqual(self.picks,['B'])
        self.assertNotIn('2倍率-D',self.seen)
    def test_stop_at_first_qualified_batch(self):
        nodes = {'2倍率-D': 120, 'Z': 420, 'B': 420, **{str(i): 490 for i in range(6)}, 'Fast': 90}
        self.trial(972, nodes)
        self.assertEqual(self.picks, ['Z'])
        self.assertCountEqual(self.seen, list(nodes)[1:9])

    def test_finish_low_rate_first(self):
        nodes = {'10倍率-D': 100, '2倍率-C': 160, **{str(i): 501 for i in range(8)}, 'Last': 500}
        self.trial(530, nodes)
        self.assertEqual(self.picks, ['Last'])
        self.assertCountEqual(self.seen, list(nodes)[2:])
        nodes['Last'] = None
        self.trial(530, nodes)
        self.assertEqual(self.picks, ['2倍率-C'])
        self.assertEqual(self.seen[-2:], ['Last', '2倍率-C'])

    def test_connect_boundary(self):
        msg = '[TCP] 127.0.0.1:1 --> test:443 match Match using ' + m.PARENT + '[A]'
        for ms, expected in [(180, None), (300, None), (301, None), (499.99, None), (500, 500), (501, 501)]:
            parser = m.Events()
            parser.receive('Auth success from 127.0.0.1:1 -> ', 1)
            parser.receive(msg, 1 + ms / 1000)
            self.assertEqual(parser.connect_ms, expected)

    def test_failover(self):
        self.trial(None,{'10倍率-X':98,'B':None,'C':574,'2倍率-D':240,'2倍率-E':221,'5倍率-H':180})
        self.assertEqual(self.picks,['2倍率-E'])
        self.assertCountEqual(self.seen,['B','C','2倍率-D','2倍率-E'])
    def test_none(self):
        self.assertEqual(self.trial(501,{'B':None,'C':0,'2倍率-D':501,'5倍率-E':800}),'no_candidate')
        self.assertEqual(self.picks,[])
    def test_manual(self):
        self.assertEqual(self.trial(444,{},manual=True),'paused')
    def test_user_change(self):
        self.assertEqual(self.trial(550,{'B':200},change=True),'selection_changed')
        self.assertFalse(self.picks)
    def test_previous_node(self):
        self.assertEqual(self.trial(550,{'B':200},target='C'),'selection_changed')
        self.assertFalse(self.picks)
    def test_stalled_candidate(self):
        self.assertEqual(self.trial(550,{'B':-1,'C':148}),'switched')
        self.assertEqual(self.picks,['C'])
    def test_pair(self):
        for delay in (0.17,0.30,0.301,0.499,0.50,0.9):
            e=m.Events()
            self.assertIsNone(e.receive('Auth success from 127.0.0.1:4321 -> ',0))
            msg='[TCP] 127.0.0.1:4321 --> example.org:443 match Match using '+m.PARENT+'[A]'
            self.assertEqual(e.receive(msg,delay),('slow_connect','A') if delay>=.50 else None)
    def test_ignore_missing_or_expired_start(self):
        parser = m.Events()
        msg = '[TCP] 127.0.0.1:1 --> test:443 match Match using ' + m.PARENT + '[A]'
        self.assertIsNone(parser.receive(msg, 1))
        parser.receive('Auth success from 127.0.0.1:1 -> ', 1)
        self.assertIsNone(parser.receive(msg, 61.001))
        self.assertIsNone(parser.receive(msg, 62))

    def test_other(self):
        e=m.Events()
        self.assertIsNone(e.receive('Auth success from 127.0.0.1:1 -> ',0))
        self.assertIsNone(e.receive('[TCP] 127.0.0.1:1 --> host:443 match Match using DIRECT',1))
        self.assertIsNone(e.receive('[TCP] dial DIRECT (match Match/) a --> b error: timeout',1))
        self.assertEqual(e.receive('[TCP] dial '+m.PARENT+' (match Match/) a --> b error: timeout',1),('dial_failed',None))
if __name__ == "__main__":
    unittest.main()
