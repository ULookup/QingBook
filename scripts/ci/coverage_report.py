"""Compare statement coverage on both snapshots and on changed Go blocks."""
from collections import defaultdict
import os
from pathlib import Path
import re
import subprocess
import sys


def profile(lines):
    # Go emits one line per block and importing test package with -coverpkg.
    # Combine hits on a block before counting its statements.
    blocks = {}
    for line in lines:
        if line.startswith("mode:"):
            continue
        location, statements, hits = line.rsplit(maxsplit=2)
        file, span = location.rsplit(":", 1)
        if file.endswith(".pb.go"):
            continue
        key = (file.removeprefix("qingbook/"), span)
        blocks[key] = int(statements), bool(int(hits)) or blocks.get(key, (0, False))[1]
    if not blocks:
        raise ValueError("empty Go coverage profile")
    return blocks


def ranges(base):
    changed = defaultdict(list)
    files = subprocess.check_output(["git", "diff", "-z", "--no-renames", "--name-only",
                                     "--diff-filter=AMT", base, "HEAD", "--", "internal"])
    for file in files.split(b"\0"):
        if not file.endswith(b".go") or file.endswith((b".pb.go", b"_test.go")):
            continue
        diff = subprocess.check_output(["git", "diff", "-U0", "--no-renames", base,
                                        "HEAD", "--", os.fsdecode(file)])
        for hunk in re.finditer(rb"^@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", diff, re.M):
            start, count = int(hunk[1]), int(hunk[2] or 1)
            if count:
                changed[os.fsdecode(file)].append((start, start + count - 1))
    return changed


def percent(blocks, changes=None):
    total = hit = 0
    for (file, span), (count, covered) in blocks.items():
        if changes is not None:
            start, end = (int(p.split(".")[0]) for p in span.split(","))
            if not any(a <= end and b >= start for a, b in changes.get(file, ())):
                continue
        total += count
        if covered:
            hit += count
    return 100 * hit / total if total else None


def main(base, original, current):
    previous = percent(profile(Path(original).read_text().splitlines()))
    blocks = profile(Path(current).read_text().splitlines())
    now, patch = percent(blocks), percent(blocks, ranges(base))
    if previous is None or now is None:
        raise ValueError("missing coverage denominator")
    subset = f"{patch:.2f}%" if patch is not None else "no instrumented blocks changed"
    report = (f"### Statement coverage\n\nBase {previous:.2f}% → PR {now:.2f}% "
              f"({now-previous:+.2f} pp). Changed blocks: {subset}.\n")
    print(report)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print(report, file=out)
    if now < 80 or now < previous - 0.5 or (patch is not None and patch < 80):
        print("::warning::Check statement coverage and the tests for changed blocks.")


if __name__ == "__main__":
    main(*sys.argv[1:])
