"""Exercise policy decisions independently of this checkout's test counts."""
import io
import json
import unittest

from coverage_report import percent, profile
from dependencies import advisories, high_risk
from performance import compare, samples
from plan import FULL, suites
from results import check


class Planning(unittest.TestCase):
    def test_docs_optimization_has_a_narrow_boundary(self):
        docs = ["README.md", "docs/嵌套/新 文档.md"]
        self.assertEqual(suites(docs, release=True), ["docs"])
        for old in ["internal/writequeue/producer.go", "deploy/mysql/init.sh", "go.sum",
                    ".github/workflows/pr-ci.yml", "unclassified", "docs/migrate.sh"]:
            with self.subTest(old=old):
                # A rename into docs must not conceal the deleted source.
                self.assertIn("async", suites([old, *docs]))
        self.assertTrue(FULL.issubset(suites([])))

    def test_combined_risk_and_release(self):
        paths = ["internal/events/relay.go", "internal/services/calendar/activity.go"]
        self.assertTrue({"replicas", "async", "sync"}.issubset(suites(paths)))
        self.assertTrue(FULL.issubset(suites(paths, release=True)))
        self.assertTrue(FULL.issubset(suites(["internal/app/main.go"])))
        self.assertIn("replication", suites(["internal/services/message-store/layout.go"]))


class Outcomes(unittest.TestCase):
    @staticmethod
    def issues(suite, *events):
        records = (json.dumps({"Action": action, "Test": name, "Output": text})
                   for action, name, text in events)
        return check(suite, records)[1]

    def test_zero_matches_or_missing_specialist_test(self):
        self.assertTrue(self.issues("redis", ("pass", "", "")))
        self.assertTrue(self.issues("kafka", ("pass", "TestUnrelated", "")))

    def test_only_a_declared_delegation_is_allowed(self):
        other = ("pass", "TestExample", "")
        ignored = ("skip", "TestExample/cross-region", "")
        self.assertTrue(self.issues("redis", other, ignored))
        required = [("pass", "TestAnonymousCommandBoundary", ""),
                    ("pass", "TestNATSInterestReconnect", "")]
        reason = ("output", ignored[1], "[requires:mysql] needs a disposable schema")
        self.assertFalse(self.issues("race", *required, reason, ignored))
        self.assertTrue(self.issues("mysql", ("pass", "TestMySQLBatchSummary", ""),
                                    ("pass", "TestMySQLConcurrentFirstAppend", ""), reason, ignored))

    def test_package_skip_without_test_files_is_harmless(self):
        self.assertFalse(self.issues("redis", ("skip", "", ""),
                                     ("pass", "TestExample", "")))


class DependencyReview(unittest.TestCase):
    def test_risk_is_compared_by_advisory_and_module(self):
        def report(module, score):
            return advisories([{"package": {"name": module, "ecosystem": "Go"},
                                "groups": [{"ids": ["GO-example", "alias"], "max_severity": score}]}])

        base = report("existing", "8.5")
        pr = base | report("new", "7.0") | report("low", "3.2") | report("unknown", "")
        self.assertEqual(high_risk(pr) - high_risk(base), {("Go", "new", "GO-example")})


class Performance(unittest.TestCase):
    def test_compare_only_successful_runs_at_same_load(self):
        attrs = {}
        stream = [json.dumps({"Test": "TestLoad", "Action": "attr", "Key": key, "Value": value})
                  for key, value in (("p95_ns", "18000000"), ("workload", "10 readers"))]
        check("perf-example", stream, attrs)
        self.assertFalse(samples([{"issues": ["timeout"], "measurements": attrs}]))
        current = samples([{"issues": [], "measurements": attrs}])
        key = ("TestLoad", "10 readers")
        self.assertEqual(current[key], 18)
        history = [{key: 10}, {key: 11}, {("TestLoad", "5 readers"): 10}]
        self.assertFalse(next(compare(current, history))[1])
        # A slow outlier has little influence on the reference median.
        history.append({key: 200})
        self.assertTrue(next(compare(current, history))[1])
        self.assertFalse(next(compare({key: 12}, history))[1])


class Coverage(unittest.TestCase):
    def test_count_unique_statements_and_intersect_changed_blocks(self):
        blocks = profile(["mode: set", "qingbook/a.go:1.3,4.9 3 0",
                          "qingbook/a.go:1.3,4.9 3 1", "qingbook/a.go:6.1,6.6 1 0",
                          "qingbook/auto.pb.go:4.2,5.7 12 0"])
        self.assertEqual(percent(blocks), 75)
        self.assertEqual(percent(blocks, {"a.go": [(2, 2)]}), 100)
        self.assertEqual(percent(blocks, {"a.go": [(6, 8)]}), 0)
        self.assertIsNone(percent(blocks, {"a.go": [(9, 10)]}))


if __name__ == "__main__":
    unittest.main()
