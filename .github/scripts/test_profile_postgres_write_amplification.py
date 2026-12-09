"""Synthetic regression tests for the P0 counter attribution report."""
import copy
import unittest
from profile_postgres_write_amplification import compare, COUNTERS


def statement(fingerprint, family, calls, wal, userid="10"):
    row = dict.fromkeys(COUNTERS, 0)
    row.update(fingerprint=fingerprint, family=family, calls=calls,
               wal_bytes=str(wal), userid=userid)
    return row


def fixture():
    return {
        "database": "workflow", "serverStarted": "start",
        "statementInfo": {"stats_reset": "reset", "dealloc": 0},
        "wal": {"bytes": "1000", "records": 5, "fpi": 0, "reset": None},
        "db": {"reset": None, "commits": 100, "rollbacks": 0,
               "inserted": 20, "updated": 30, "deleted": 0},
        "statements": [statement("1", "task_queue", 10, 100),
                       statement("1", "task_queue", 2, 20, "11")]
    }


class AttributionTests(unittest.TestCase):
    def test_normalizes_verified_completions_and_distinguishes_users(self):
        before = fixture()
        after = copy.deepcopy(before)
        after["statements"][0].update(calls=14, wal_bytes="180")
        after["statements"][1].update(calls=4, wal_bytes="40")
        after["statements"].append(statement("2", "history", 2, 40))
        after["wal"]["bytes"] = "1300"
        after["db"]["commits"] = 110
        report = compare(before, after, 2)
        self.assertEqual(report["statementTotals"]["calls"], 8)
        self.assertEqual(report["statementTotals"]["wal_bytes"], 140)
        self.assertEqual(report["perWorkflow"]["statements"]["wal_bytes"], 70)
        self.assertEqual(report["perWorkflow"]["clusterWal"]["bytes"], 150)
        self.assertEqual(report["perWorkflow"]["database"]["commits"], 5)
        self.assertEqual(report["families"][0]["family"], "task_queue")

    def test_rejects_reset_eviction_restart_and_regression(self):
        for section, field, value in [
            ("statementInfo", "stats_reset", "new"),
            ("statementInfo", "dealloc", 1),
            ("wal", "reset", "new"),
            ("db", "reset", "new"),
            ("wal", "bytes", "999"),
        ]:
            with self.subTest(section=section, field=field):
                before = fixture()
                after = copy.deepcopy(before)
                after[section][field] = value
                with self.assertRaises(ValueError):
                    compare(before, after, 1)
        before = fixture()
        for modification in (
            lambda a: a.update(serverStarted="other"),
            lambda a: a["statements"].pop(),
            lambda a: a["statements"][0].update(calls=9),
        ):
            after = copy.deepcopy(before)
            modification(after)
            with self.assertRaises(ValueError):
                compare(before, after, 1)

    def test_rejects_zero_completions(self):
        with self.assertRaises(ValueError):
            compare(fixture(), fixture(), 0)


if __name__ == "__main__":
    unittest.main()
