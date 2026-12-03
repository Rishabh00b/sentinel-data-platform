from datetime import datetime, timezone
from itertools import islice
import unittest
from sentinel.simulate import events, scenarios

class Generator(unittest.TestCase):
    def test_reproducible_faults(self):
        start = datetime(2026,1,1,tzinfo=timezone.utc)
        def sample():
            return list(islice(scenarios(events(7,start),7,1,1,1),8))
        rows = sample()
        self.assertEqual(rows,sample())
        self.assertEqual(rows[0],rows[1])
        self.assertEqual(rows[0]["amount_paise"],0)
        self.assertLess(datetime.fromisoformat(rows[0]["occurred_at"]),start)
