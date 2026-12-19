"""Select PR checks from the effective merge diff, including both sides of renames."""
import json
import os
import subprocess
from pathlib import PurePosixPath

BASE = ["quality", "build", "protocol", "race", "middleware", "deploy", "coverage"]
FULL = {"sync", "replicas", "async", "replication"}


def suites(paths, release=False):
    # Only known documentation can opt out. Unclassified paths and empty
    # diffs (e.g. after a retarget) exercise every topology.
    code = [p for p in paths if not (p == "README.md" or
            (p.startswith("docs/") and p.endswith(".md")))]
    if paths and not code:
        return ["docs"]
    extra = set(FULL) if release or not code else set()
    for path in code:
        parts = PurePosixPath(path).parts
        if path.startswith(("internal/services/message-store/", "internal/replication/")):
            extra.update(FULL)
        elif path.startswith(("internal/writequeue/", "internal/events/",
                              "internal/services/message/", "internal/services/conversation/",
                              "internal/services/receipt/", "internal/services/group/")):
            extra.update(("sync", "async"))
        elif path.startswith(("internal/gateway/", "internal/services/auth/")):
            extra.update(("sync", "replicas", "async"))
        elif path.startswith(("internal/services/assistant/", "internal/services/calendar/",
                              "internal/services/config-center/")):
            extra.update(("sync", "replicas"))
        elif path.startswith(("internal/services/space/", "internal/services/friend/",
                              "internal/services/user/", "internal/cache/")):
            extra.add("sync")
        elif path.startswith("deploy/observe/"):
            extra.add("async")
        else:
            extra.update(FULL)
        if parts[-1].endswith(".proto"):
            extra.update(("sync", "async"))
    return ["docs", *BASE, *sorted(extra)]


def main():
    base = os.environ["BASE_SHA"]
    # Compare the actual checkout with the target snapshot. -z keeps filenames
    # containing spaces, newlines and non-ASCII characters unambiguous.
    diff = subprocess.check_output(["git", "diff", "--no-renames", "--name-only",
                                    "-z", base, "HEAD"])
    paths = [os.fsdecode(p) for p in diff.split(b"\0") if p]
    selected = suites(paths, os.environ["BASE_BRANCH"] in ("main", "refs/heads/main"))
    print("Selected suites:", ", ".join(selected))
    with open(os.environ["GITHUB_OUTPUT"], "a") as out:
        print("suites=" + json.dumps(selected), file=out)


if __name__ == "__main__":
    main()
