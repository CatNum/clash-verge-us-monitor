import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
import monitor as m


class HistoryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.at = int(time.time())
        self.day = self.at // m.DAY
        self.old = dict(state='switched', at=self.at, old='A', current='B', before=None, delay=175)

    def test_import_once_and_keep_more_than_fifty(self):
        history = m.History(self.path, [self.old])
        for _ in range(60):
            history.record(dict(at=self.at, state='ok', current='B', delay=199))
        history = m.History(self.path, [self.old])
        rows = [json.loads(line) for line in history.read(self.day).splitlines()]
        self.assertEqual(len(rows), 62)
        self.assertEqual(rows[1], self.old)
        self.assertEqual(rows[0]['since'], self.at)

    def test_candidate_measurements_are_separate(self):
        h = m.History(self.path, [])
        group = dict(now='A', all=['A','B','C','D','2倍率-X'])
        results = {m.AUTO: 540, 'B': None, 'C': 270, 'D': 199}
        def fake_api(path, target=None):
            return {'now': 'D'}
        with patch.object(m, 'history', h), patch.object(m, 'active', return_value=group), \
             patch.object(m, 'test', side_effect=results.__getitem__) as test, patch.object(m, 'api', fake_api):
            self.assertEqual(m.check('slow_connect', 'A')['current'], 'D')
            self.assertEqual(test.call_count, 4)
        rows = [json.loads(line) for line in h.read(self.day).splitlines()]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]['state'], 'candidates')
        self.assertEqual(rows[1]['readings'], {'B': None, 'C': 270, 'D': 199})

    def test_prune_and_validate(self):
        old = self.path / f'{self.day - 30}.jsonl'
        old.touch()
        h = m.History(self.path, [])
        self.assertFalse(old.exists())
        for day in (self.day-30, self.day+1):
            with self.assertRaises(ValueError):
                h.read(day)
