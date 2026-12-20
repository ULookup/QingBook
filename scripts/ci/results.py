"""Verify go test -json outcomes. A skipped package without tests is normal."""
import collections
import json
import os
import re
import sys
from pathlib import Path

# The disabled resources differ by suite. Tooling such as Helm or nats-server
# is mandatory, so a missing executable must never silently waive its tests.
DELEGATED = {
    "race": {"mysql", "replication", "async", "ingress", "elasticsearch"},
    "sync": {"local", "async", "ingress"},
    "async": {"local", "ingress"},
    "cluster": {"local"},
}
# A renamed, missing or mistyped -run selection must not pass as an empty run.
REQUIRED = {
    "race": {"TestAnonymousCommandBoundary", "TestNATSInterestReconnect"},
    "mysql": {"TestMySQLBatchSummary", "TestMySQLConcurrentFirstAppend"},
    "kafka": {"TestKafkaWriteDelivery"},
    "elasticsearch": {"TestElasticsearch", "TestElasticsearchBridge", "TestElasticsearchAutomaticRepair"},
    "replication": {"TestMySQLMonitor", "TestMySQLReshard"},
    "sync": {"TestTwoGatewaysAndRevocation", "TestAnonymousCommandBoundary"},
    "async": {"TestTwoGatewaysAndRevocation", "TestAsyncWrites"},
    "cluster": {"TestAsyncWrites", "TestPerformanceBurst", "TestTLSIngress"},
}


def check(suite, stream, measurements=None):
    reasons, passed, issues = {}, set(), []
    counts = collections.Counter()
    recent = collections.deque(maxlen=25)
    for line in stream:
        try:
            event = json.loads(line)
        except ValueError:
            # Docker/Make progress surrounding the JSON stream.
            print(line, end="")
            continue
        if not isinstance(event, dict):
            continue
        action = event.get("Action")
        name = event.get("Test", "")
        key = (event.get("Package", ""), name)
        if action == "attr" and measurements is not None and event["Key"] in {"p95_ns", "workload"}:
            measurements.setdefault(name, {})[event["Key"]] = event["Value"]
        if action in ("output", "build-output"):
            output = event.get("Output", "")
            recent.append(output)
            marker = re.search(r"\[requires:([a-z]+)\]", output)
            if marker:
                reasons[key] = marker.group(1)
            if suite.startswith("perf-") and name:
                print(output, end="")
        if action in ("fail", "build-fail"):
            issues.append("failed " + " ".join(key))
            print("".join(recent), file=sys.stderr)
            recent.clear()
        if not name or action not in ("pass", "fail", "skip"):
            continue
        if action == "skip" and reasons.get(key) not in DELEGATED.get(suite, set()):
            issues.append("unexpected skip " + " ".join(key))
        if "/" not in name:
            counts[action] += 1
            if action == "pass":
                passed.add(name)
    if not passed:
        issues.append("no top-level tests passed")
    for name in sorted(REQUIRED.get(suite, set()) - passed):
        issues.append("missing required test " + name)
    return counts, issues


def main(suite):
    measurements = {}
    counts, issues = check(suite, sys.stdin, measurements)
    report = (f"**{suite}** — {counts['pass']} passed, {counts['skip']} skipped, "
              f"{counts['fail']} failed")
    print(report)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
            print(report, file=summary)
    if "CI_REPORTS" in os.environ:
        target = Path(os.environ["CI_REPORTS"]) / (suite + ".json")
        target.write_text(json.dumps({"counts": counts, "issues": issues,
                                      "measurements": measurements}, indent=2))
    if issues:
        raise SystemExit("\n".join(issues))


if __name__ == "__main__":
    main(sys.argv[1])
