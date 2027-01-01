"""Negative controls exercise a temporary copy, never the reference evidence."""

import json
import tempfile
import unittest
from pathlib import Path

from check import check


class EvidenceTest(unittest.TestCase):
    def reject(self, label, field, value, file="events.jsonl"):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(__file__).parent / "results" / file
            data = [json.loads(s) for s in source.read_text().splitlines()]
            target = next(row for row in data if row["type"] == label)
            self.assertNotEqual(target[field], value)
            target[field] = value
            (Path(tmp) / file).write_text("".join(json.dumps(r) + "\n" for r in data))
            with self.assertRaises(AssertionError):
                check(Path(tmp))

    def test_balance(self):
        self.reject("audit", "balances", [0] * 4)

    def test_wrong_recipient_digest(self):
        self.reject("audit", "sha256", "0" * 64)

    def test_retry_counter(self):
        self.reject("bench", "deadlocks", 999)

    def test_missing_lock(self):
        self.reject("edge", "status", "GRANTED/GRANTED")

    def test_uncommitted_visible(self):
        self.reject("boundary", "external_rows", "1", "boundary.jsonl")


if __name__ == "__main__":
    unittest.main()
