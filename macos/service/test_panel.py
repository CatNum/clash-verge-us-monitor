import json,unittest,tempfile
import monitor as m
from unittest.mock import patch
from pathlib import Path

class Cases(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        m.STATUS=Path(d.name)/'status.json'
        self.auto=True
        self.node='🇺🇸 A'
        self.samples=[]
        def read(path):
            if path==m.proxy(m.PARENT):return {'now':m.AUTO if self.auto else self.node}
            if path==m.proxy(m.AUTO):return {'now':self.node,'history':[dict(delay=800)]}
            self.assertFalse(path.endswith(('/delay','/healthcheck')))
            return dict(history=self.samples)
        mock=patch.object(m,'api',read)
        mock.start()
        self.addCleanup(mock.stop)
    def test_migration(self):
        m.STATUS.write_text(json.dumps(dict(at=20,current=self.node,delay=125)))
        m.save(dict(state='listening'))
        self.assertEqual(m.snapshot(),dict(node=self.node,ms=125,at=20))
    def test_node_change(self):
        m.save(dict(state='ok',current=self.node,delay=178))
        self.assertEqual(m.snapshot()['ms'],178)
        self.node='🇺🇸 B'
        self.assertIsNone(m.snapshot()['ms'])
        self.samples=[dict(time='2026-12-24T15:03:04.123456789+08:00',delay=238)]
        self.assertEqual(m.snapshot()['ms'],238)
        m.save(dict(state='switched',current=self.node,delay=170))
        self.assertEqual(m.snapshot()['ms'],170)
    def test_manual(self):
        m.save(dict(state='ok',current=self.node,delay=138))
        self.auto=False
        self.samples=[dict(time='2026-12-24T15:03:04+08:00',delay=184)]
        self.assertEqual(m.snapshot()['ms'],184)
    def test_timeout(self):
        m.save(dict(state='no_candidate',current=self.node,delay=None))
        self.assertIsNotNone(m.snapshot()['at'])
        self.assertIsNone(m.snapshot()['ms'])
if __name__ == "__main__":
    unittest.main()
