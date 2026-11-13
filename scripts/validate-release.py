#!/usr/bin/env python3
"""Validate a release version and exact tagged source without changing Git state."""
import argparse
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--output", type=Path, help="GitHub Actions output file")
    args = parser.parse_args()
    try:
        version, commit = validate_source(args.tag)
    except (ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Release validation failed: {error}\n")
    if args.output:
        with args.output.open("a") as output:
            output.write(f"version={version}\ncommit={commit}\n")
    print(f"Validated {args.tag} at {commit}")
