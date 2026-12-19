"""Scan both Go manifests with the same OSV database. No application code runs."""
import json
import os
from pathlib import Path
import subprocess
import tempfile


def advisories(packages):
    # Count an advisory once even if several databases give it different IDs.
    findings = {}
    for item in packages:
        package = item["package"]
        for group in item.get("groups", []):
            aliases = group["ids"]
            advisory = next((i for i in aliases if i.startswith("GO-")), min(aliases))
            key = (package["ecosystem"], package["name"], advisory)
            score = group.get("max_severity")
            findings[key] = float(score) if score else None
    return findings


def high_risk(findings):
    return {key for key, score in findings.items() if score is not None and score >= 7}


def scan(tmp):
    command = ["osv-scanner", "scan", "source", "--no-call-analysis=go",
               "--all-packages", "--format=json", "--output-file=scan.json"]
    for label, ref in (("base", os.environ["BASE_SHA"]), ("pr", "HEAD")):
        manifest = tmp / label / "go.mod"
        manifest.parent.mkdir()
        manifest.write_bytes(subprocess.check_output(["git", "show", ref + ":go.mod"]))
        command.extend(["--lockfile", str(manifest)])
    result = subprocess.run(command, cwd=tmp)
    # Exit 1 means OSV found advisories. Tool, network and parse failures
    # must not turn into an empty (and therefore passing) comparison.
    if result.returncode not in (0, 1):
        result.check_returncode()
    data = json.loads((tmp / "scan.json").read_text())
    both = {Path(r["source"]["path"]).parent.name: advisories(r["packages"])
            for r in data["results"] if r.get("packages")}
    if set(both) != {"base", "pr"} or (result.returncode and not any(both.values())):
        raise ValueError("OSV did not produce two complete Go dependency reports")
    return both["base"], both["pr"]


def main():
    with tempfile.TemporaryDirectory() as directory:
        base, pr = scan(Path(directory))
    new = high_risk(pr) - high_risk(base)
    unrated = sum(score is None for score in pr.values())
    report = (f"Go dependency advisories (no reachability analysis): "
              f"{len(high_risk(pr))} high/critical, {len(new)} newly introduced, "
              f"{unrated} without a score.")
    print(report)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print(report, file=out)
    for key in sorted(new):
        print(*key, pr[key])
    if new:
        raise SystemExit("Resolve new high or critical dependency advisories before merging.")


if __name__ == "__main__":
    main()
