#!/usr/bin/env python3
"""Validate the fork manifest, locate its commits, or run its focused checks."""

import argparse
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-series", action="store_true")
    parser.add_argument("--test", metavar="PATCH", help="patch id, or all")
    args = parser.parse_args()
    manifest = json.loads((ROOT / "docs/fork-patches.json").read_text())
    patches = manifest["patches"]
    seen = set()
    contracts = set(manifest["upstream_owned"]["contracts"])
    for patch in patches:
        patch_id = patch["id"]
        if patch_id in seen or not set(patch["depends_on"]).issubset(seen):
            raise ValueError(f"duplicate patch or dependency out of order: {patch_id}")
        seen.add(patch_id)
        for contract in patch["contracts"]:
            if contract in contracts:
                raise ValueError(f"contract has multiple owners: {contract}")
            contracts.add(contract)
        if not patch["focused_tests"]:
            raise ValueError(f"no focused checks: {patch_id}")
        if "commit_range" in patch:
            endpoints = patch["commit_range"]
            if not isinstance(endpoints, list) or len(endpoints) != 2 or not all(
                isinstance(oid, str) and len(oid) == 40
                and all(char in "0123456789abcdef" for char in oid)
                for oid in endpoints
            ):
                raise ValueError(f"invalid commit range: {patch_id}")
        for command in patch["focused_tests"] + patch.get("additional_checks", []):
            if not command or command[:2] not in (["cargo", "test"], ["python3", "-I"]):
                raise ValueError(f"invalid focused test command: {patch_id}")
    if contracts != manifest["contracts"].keys():
        raise ValueError("contract definitions and patch/upstream ownership differ")

    if args.verify_series:
        subprocess.run(
            ["git", "merge-base", "--is-ancestor", manifest["upstream_base"], "HEAD"],
            cwd=ROOT,
            check=True,
        )
        log = subprocess.check_output(
            ["git", "log", "--reverse", "--format=%H%x00%P%x00%B%x00",
             f"{manifest['upstream_base']}..HEAD"],
            cwd=ROOT,
            text=True,
        ).split("\0")
        history = []
        positions = {}
        trailers = {}
        for index in range(0, len(log) - 1, 3):
            commit = log[index].strip()
            parents = log[index + 1].split()
            body = log[index + 2]
            positions[commit] = len(history)
            history.append((commit, parents))
            for line in body.splitlines():
                if line.startswith("Fork-Patch: "):
                    patch_id = line.removeprefix("Fork-Patch: ").strip()
                    if patch_id not in seen or patch_id in trailers:
                        raise ValueError(f"unknown or repeated patch trailer: {patch_id}")
                    trailers[patch_id] = positions[commit]

        previous_end = -1
        series = []
        for patch in patches:
            patch_id = patch["id"]
            if "commit_range" in patch:
                if patch_id in trailers:
                    raise ValueError(f"patch has both a trailer and a commit range: {patch_id}")
                first, last = patch["commit_range"]
                if first not in positions or last not in positions:
                    raise ValueError(f"patch range endpoint is outside the series: {patch_id}")
                start, end = positions[first], positions[last]
                if end < start or any(
                    len(parents) != 1
                    or (index > start and parents[0] != history[index - 1][0])
                    for index, (_, parents) in enumerate(history[start:end + 1], start)
                ):
                    raise ValueError(f"patch range is not a linear commit sequence: {patch_id}")
                if any(start <= position <= end for position in trailers.values()):
                    raise ValueError(f"patch range includes a feature trailer: {patch_id}")
            else:
                if patch_id not in trailers:
                    raise ValueError(f"missing feature commit: {patch_id}")
                start = end = trailers[patch_id]
            if start <= previous_end:
                raise ValueError(f"patches overlap or are out of manifest order: {patch_id}")
            previous_end = end
            series.extend((commit, patch_id) for commit, _ in history[start:end + 1])

        for commit, patch_id in series:
            print(f"{commit} {patch_id}")

    if args.test:
        selected = patches if args.test == "all" else [p for p in patches if p["id"] == args.test]
        if not selected:
            parser.error(f"unknown patch: {args.test}")
        for patch in selected:
            print(f"Checking {patch['id']}", flush=True)
            for command in patch["focused_tests"] + patch.get("additional_checks", []):
                subprocess.run(command, cwd=ROOT, check=True)
    elif not args.verify_series:
        for patch in patches:
            print(f"{patch['id']}: {', '.join(patch['contracts'])}")
        print(f"{len(patches)} patches; {len(contracts)} contracts including upstream-owned behavior")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
