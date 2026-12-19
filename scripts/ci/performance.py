"""Report latency changes without turning shared-runner jitter into a failure."""
import io
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import zipfile


def samples(reports):
    return {(name, attrs["workload"]): int(attrs["p95_ns"]) / 1e6
            for report in reports if not report["issues"]
            for name, attrs in report["measurements"].items()}


def api(path):
    return subprocess.check_output(["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/{path}"],
                                   timeout=20)


def history():
    # Never consume PR artifacts or compare different branches. Read only
    # small JSON reports in memory, without unpacking files into the workspace.
    data = json.loads(api("artifacts?name=qingbook-" + os.environ["SUITE"]))
    for item in data["artifacts"]:
        ref = item["workflow_run"]
        if (item["expired"] or item["size_in_bytes"] > 1_000_000
                or ref["head_branch"] != os.environ["GITHUB_REF_NAME"]
                or ref["id"] >= int(os.environ["GITHUB_RUN_ID"])):
            continue
        run = json.loads(api(f"runs/{ref['id']}"))
        if (run["path"] != ".github/workflows/deep-regression.yml"
                or run["event"] not in {"schedule", "workflow_dispatch"}
                or run["conclusion"] != "success"):
            continue
        with zipfile.ZipFile(io.BytesIO(api(f"artifacts/{item['id']}/zip"))) as archive:
            yield samples(json.loads(archive.read(f)) for f in archive.infolist()
                          if f.filename.startswith("perf-") and f.filename.endswith(".json")
                          and f.file_size < 100_000)


def compare(current, prior):
    for key, value in current.items():
        previous = [run[key] for run in prior if run.get(key, 0) > 0][:5]
        line = f"- {key[0]} (`{key[1]}`) — {value:.2f} ms"
        if len(previous) < 3:
            yield line + f" · collecting baseline ({len(previous)}/3 previous runs)", False
            continue
        baseline = median(previous)
        change = 100 * (value - baseline) / baseline
        yield (line + f" · median of last {len(previous)} runs {baseline:.2f} ms ({change:+.1f}%)",
               change > 30)


def main():
    current = samples(json.loads(p.read_text()) for p in Path(os.environ["CI_REPORTS"]).glob("perf-*.json"))
    if not current:
        raise ValueError("no load test measurements recorded")
    prior = []
    try:
        for sample in history():
            prior.append(sample)
            if all(sum(key in run for run in prior) >= 5 for key in current):
                break
    except (subprocess.SubprocessError, ValueError, KeyError, zipfile.BadZipFile) as exc:
        print(f"::warning::Performance history unavailable ({type(exc).__name__})")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
        print("### P95 latency on shared runners (advisory)\n", file=out)
        for line, warn in compare(current, prior):
            print(line, file=out)
            print(("::warning::" if warn else "") + line)


if __name__ == "__main__":
    main()
