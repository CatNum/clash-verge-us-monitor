import json,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
import monitor as m
class Tests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        m.STATUS=Path(d.name)/'status.json'
    def rows(self):return json.loads(m.STATUS.read_text())['events']
    def test_existing(self):
        initial=dict(state='ok',at=10,current='B',delay=88,reason='slow_connect',last_switch=dict(at=5,old='A',new='B',trigger_ms=None,rate=1,reason='dial_failed',delay=111))
        m.STATUS.write_text(json.dumps(initial))
        m.save(dict(state='listening'))
        self.assertEqual([v['state'] for v in self.rows()],['listening','ok','switched'])
        self.assertEqual(self.rows()[2]['old'],'A')
        m.save(dict(state='disconnected'))
        m.save(dict(state='disconnected'))
        self.assertEqual(len(self.rows()),4)
    def test_limit(self):
        for i in range(63):m.save(dict(state='ok',current='a',delay=100+i,host='private'))
        self.assertEqual([e['delay'] for e in self.rows()],list(range(162,112,-1)))
        self.assertNotIn('private',str(self.rows()))
    def test_trigger(self):
        e=m.Events()
        e.receive('Auth success from 127.0.0.1:123 -> ',0)
        reason,name=e.receive('[TCP] 127.0.0.1:123 --> private.example:443 match Match using '+m.PARENT+'[A]',.401)
        with patch.object(m,'check',return_value=dict(state='ok',current=name,delay=133)):
            m.handle(reason,name,e.connect_ms)
        self.assertEqual(self.rows()[0]['connect_ms'],401)
        self.assertNotIn('private',m.STATUS.read_text())
        e.receive('[TCP] dial '+m.PARENT+' a --> b error: timeout',1)
        self.assertIsNone(e.connect_ms)
    def test_switch(self):
        m.save(dict(state='switched',at=10,current='B',delay=100,last_switch=dict(at=10,old='A',new='B',rate=2,delay=100,reason='slow_connect',trigger_ms=310)))
        self.assertEqual(self.rows()[0]['before'],310)
        self.assertEqual(self.rows()[0]['current'],'B')
        m.save(dict(state='listening'))
        self.assertEqual(len(self.rows()),2)
if __name__ == "__main__":
    unittest.main()
