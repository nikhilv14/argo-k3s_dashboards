#!/usr/bin/env python3
"""Keep infra/log-alert-exporter/deployment.yaml in sync with rules.logql.

The bridge reads its rules from a ConfigMap data key, so the rules are embedded
in deployment.yaml. Editing rules.logql alone is a NO-OP: the ConfigMap keeps the
old rules, the bridge publishes nothing for the new names, and the PrometheusRule
that thresholds them sits at health ok while firing nothing. That happened once;
this script exists so it cannot happen again.

It rewrites the embedded block and stamps a checksum annotation on the POD
template, so a rules change also rolls the pod (a ConfigMap edit alone restarts
nothing - the bridge keeps serving the rules it loaded at start).

    python3 infra/log-alert-exporter/sync_rules.py          # rewrite in place
    python3 infra/log-alert-exporter/sync_rules.py --check  # exit 1 if stale
"""
import hashlib
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
RULES = HERE / "rules.logql"
MANIFEST = HERE / "deployment.yaml"
KEY = "  rules.logql: |"
TEMPLATE = "  template:"
POD_META = "metadata:"
POD_SPEC = "spec:"


def rendered():
    doc = json.loads(RULES.read_text())
    body = json.dumps(doc, indent=2)
    return ["    " + line for line in body.splitlines()]


def digest():
    return hashlib.sha256(RULES.read_bytes()).hexdigest()[:16]


def replace_block(lines):
    try:
        start = lines.index(KEY)
    except ValueError:
        sys.exit(f"{KEY!r} not found in {MANIFEST.name}")
    end = start + 1
    # The embedded JSON is indented 4 spaces; anything at 2 spaces is the next
    # YAML key. Getting this wrong duplicated the block instead of replacing it
    # and produced an unparseable manifest.
    while end < len(lines) and (not lines[end].strip() or lines[end].startswith("    ")):
        end += 1
    return lines[:start] + [KEY] + rendered() + lines[end:]


def stamp(lines, dg):
    for i, line in enumerate(lines):
        if line.strip().startswith("checksum/rules:"):
            indent = line[: len(line) - len(line.lstrip())]
            return lines[:i] + [f"{indent}checksum/rules: {dg}"] + lines[i + 1:]

    try:
        t = lines.index(TEMPLATE)
    except ValueError:
        sys.exit("no pod template in the Deployment")
    # Pod metadata comes BEFORE the pod spec: walk forward from template: only
    # as far as the first 4-space "metadata:" and stop if the pod spec appears
    # first. Searching for "the next metadata:" landed in a later document and
    # corrupted the manifest once - that is why the bound exists.
    m = t + 1
    while m < len(lines) and lines[m].strip() not in (POD_META, POD_SPEC):
        m += 1
    if m >= len(lines) or lines[m].strip() != POD_META:
        sys.exit("could not find the pod template metadata block")
    k = m + 1
    while k < len(lines) and lines[k].strip() != POD_SPEC:
        if lines[k].strip() == "annotations:":
            return lines[: k + 1] + [f"        checksum/rules: {dg}"] + lines[k + 1:]
        k += 1
    return (lines[: m + 1] + ["      annotations:", f"        checksum/rules: {dg}"]
            + lines[m + 1:])


def main():
    old = MANIFEST.read_text()
    new = "\n".join(stamp(replace_block(old.splitlines()), digest())) + "\n"
    if "--check" in sys.argv:
        if old != new:
            print("deployment.yaml is STALE vs rules.logql - run sync_rules.py")
            sys.exit(1)
        print("deployment.yaml is in sync with rules.logql")
        return
    if old == new:
        print("already in sync")
        return
    MANIFEST.write_text(new)
    rules = [r["name"] for r in json.loads(RULES.read_text())["rules"]]
    print(f"rewrote {MANIFEST.name}: {len(rules)} rules (last: {rules[-1]}) checksum={digest()}")


if __name__ == "__main__":
    main()
