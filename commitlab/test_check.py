"""Negative controls use the first two measured rounds, never a live DB."""

import gzip
import json
import unittest

from check import PUB, analyze, p95, parse


class EvidenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with gzip.open(PUB / "trace.jsonl.gz") as stream:
            cls.a = next(stream)
            cls.b = next(stream)

    def test_rank(self):
        self.assertEqual(p95(range(1, 201)), 190)

    def test_lost(self):
        x = json.loads(self.a)
        x["Statements"].pop()
        with self.assertRaisesRegex(ValueError, "missing statement"):
            parse(x)

    def test_replaced_id(self):
        x = json.loads(self.a)
        x["Statements"][1][4] = x["Statements"][0][4]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            parse(x)

    def test_parent(self):
        x = json.loads(self.a)
        event = next(
            w for w in x["Waits"] if w[3].endswith("/binlog") and w[4] == "sync"
        )
        event[6] = "0"
        with self.assertRaisesRegex(ValueError, "unmatched"):
            parse(x)

    def test_cond_parent(self):
        x = json.loads(self.b)
        event = next(
            w for w in x["Waits"] if w[3].endswith("::COND_done") and w[4] == "wait"
        )
        event[6] = "0"
        with self.assertRaisesRegex(ValueError, "unmatched COND_done"):
            parse(x)

    def test_shift_wait_origin(self):
        x = json.loads(self.a)
        baseline = parse(x)
        for event in x["Waits"]:
            for col in [1, 2]:
                event[col] = str(int(event[col]) + 1000000000000)
        self.assertEqual(parse(x), baseline)

    def test_different_guild(self):
        x = json.loads(self.b)
        x["Writes"][0]["Gid"] ^= 2
        with self.assertRaisesRegex(ValueError, "different write schedule"):
            analyze([self.a, json.dumps(x)])

    def test_counter_reset(self):
        x = json.loads(self.a)
        x["Counters"][2]["Innodb_os_log_fsyncs"] = 0
        with self.assertRaisesRegex(ValueError, "counter reset"):
            parse(x)

    def test_count(self):
        x = json.loads(self.b)
        x["Rows"] -= 1000
        with self.assertRaisesRegex(ValueError, "background batches"):
            parse(x)

    def test_partial(self):
        with self.assertRaisesRegex(ValueError, "incomplete run"):
            analyze([self.a, self.b])
