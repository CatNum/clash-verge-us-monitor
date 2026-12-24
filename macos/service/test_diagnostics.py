import json
import unittest
from unittest.mock import patch
import monitor as m


class Diagnostics(unittest.TestCase):
    def test_classification(self):
        for raw, want in [('lookup private: no such host','dns'),('tls: handshake failure','tls'),
                          ('connect: connection refused','refused'),('read: connection reset','reset'),
                          ('i/o timeout','timeout'),('An error occurred in the delay test','unknown')]:
            self.assertEqual(m.category(raw),want)

    def test_dial_is_separate(self):
        parser=m.Events()
        parser.receive('[TCP] dial '+m.PARENT+' a --> internal:443 error: dial tcp: connection refused',1)
        self.assertEqual(parser.dial_kind,'refused')
        parser.receive('[TCP] something unrelated',2)
        self.assertIsNone(parser.dial_kind)

    def test_safe_response(self):
        for code,kind in [(503,'tls'),(504,'timeout')]:
            with patch.object(m,'Local') as conn:
                response=conn.return_value.getresponse.return_value
                response.status=code
                response.read.return_value=b'{"message":"tls: handshake failure at private.example"}'
                info=m.measure(m.AUTO)
                self.assertEqual(info['kind'],kind)
                self.assertEqual(info['http'],code)
                self.assertIn('elapsed',info)
                self.assertNotIn('private',json.dumps(info))

    def test_unexpected_status(self):
        with patch.object(m,'api',side_effect=[{'delay':120},{'extra':{m.URL:{'alive':False}}}]):
            self.assertEqual(m.measure(m.AUTO)['kind'],'unexpected_status')

    def test_recover(self):
        with patch.object(m,'active',return_value=dict(now='A',all=['A','B'])), \
             patch.object(m,'test',side_effect=[m.TestFailure('timeout',504),500]) as test:
            v=m.check('slow_connect','A')
            self.assertEqual(v['state'],'ok')
            self.assertEqual(v['delay'],500)
            self.assertEqual(test.call_count,2)
            self.assertEqual(v['attempts'][0]['kind'],'timeout')
            self.assertEqual(v['attempts'][1]['target'],'cloudflare')
            self.assertEqual(m.event_entry(v)['attempts'],v['attempts'])

    def test_controller_does_not_force_switch(self):
        with patch.object(m,'active',return_value=dict(now='A',all=['A','B'])), \
             patch.object(m,'test',side_effect=OSError('private')) as test:
            v=m.check('slow_connect','A')
            self.assertEqual(v['state'],'controller_error')
            self.assertEqual(test.call_count,1)
            self.assertNotIn('private',json.dumps(v))

    def test_skip_if_changed(self):
        with patch.object(m,'active',side_effect=[dict(now='A',all=['A','B']),None]), \
             patch.object(m,'test',side_effect=[m.TestFailure('timeout')]) as test:
            self.assertEqual(m.check('slow_connect','A')['state'],'selection_changed')
            self.assertEqual(test.call_count,1)
