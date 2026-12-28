#!/usr/bin/env python3
"""Validate a release version and exact tagged source without changing Git state."""
import argparse
import json
from pathlib import Path
import re
import subprocess


def version_from_tag(tag):
    match = re.fullmatch(r"v((?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)", tag)
    if not match:
        raise ValueError("Release tags must look like v1.2.3 or v1.2.3-alpha.1.")
    version = match[1]
    prerelease = version.partition("-")[2]
    if re.search(r"(?:^|[.-])snapshot(?:[.-]|$)", prerelease, re.IGNORECASE):
        raise ValueError("Snapshot versions cannot be released.")
    if any(part.isdigit() and len(part) > 1 and part.startswith("0") for part in prerelease.split(".")):
        raise ValueError("Numeric prerelease identifiers must not have leading zeros.")
    return version


def validate_source(tag, branch_ref="refs/remotes/origin/main"):
    version = version_from_tag(tag)

    def git(*arguments):
        return subprocess.check_output(["git", *arguments], text=True).strip()

    head = git("rev-parse", "--verify", "HEAD")
    tagged = git("rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}")
    if head != tagged:
        raise ValueError("HEAD must be the exact release-tagged commit.")
    subprocess.run(["git", "merge-base", "--is-ancestor", head, branch_ref], check=True)
    return version, head


def require_ci(commit):
    # Scope the query to the workflow, then check the returned run itself.
    path = ("repos/{owner}/{repo}/actions/workflows/ci.yml/runs"
            f"?event=push&branch=main&head_sha={commit}&status=success")
    response = subprocess.check_output(["gh", "api", path], text=True, timeout=30)
    for run in json.loads(response)["workflow_runs"]:
        if (run["head_sha"] == commit and run["head_branch"] == "main" and run["event"] == "push"
                and run["status"] == "completed" and run["conclusion"] == "success"):
            print(f"CI passed on main for {commit} in run {run['id']}")
            return
    raise ValueError(f"No successful CI push to main for {commit}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--require-ci", action="store_true", help="Require successful push CI on main via gh api")
    parser.add_argument("--output", type=Path, help="GitHub Actions output file")
    args = parser.parse_args()
    try:
        version, commit = validate_source(args.tag)
        if args.require_ci:
            require_ci(commit)
    except (ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Release validation failed: {error}\n")
    if args.output:
        with args.output.open("a") as output:
            output.write(f"version={version}\ncommit={commit}\n")
    print(f"Validated {args.tag} at {commit}")
