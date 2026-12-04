#!/usr/bin/env python3
"""Writes the three-node failure-test log (Markdown, to stdout) and summary.json
from the rows' result.json files under OUT_DIR (run-all.sh calls it).

  make_log.py OUT_DIR

Each row's checks are compared with expected/<row directory>.txt: every
PASS line there must be a check that passed, every INFO line a measurement
that is present, and a check the file does not list is reported as extra.

The context lines come from the environment where it is set: FT_COMMIT (the
commit hfs was built from), FT_HFS_MODE, and the cluster's image and
nodetool version, read from node 1.
"""

import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

out = sys.argv[1]
here = os.path.dirname(os.path.abspath(__file__))


def compare(result, row_dir):
    """(matches, [differences]) of a row's checks against its expected file."""
    path = os.path.join(here, "expected", row_dir + ".txt")
    if not os.path.exists(path):
        return False, [f"no expected file {os.path.relpath(path, here)}"]
    want = []
    for line in open(path, encoding="utf-8"):
        line = line.rstrip("\n")
        if line and not line.startswith("#"):
            kind, name = line.split(" ", 1)
            want.append((kind, name))
    got = {c["name"]: c["status"] for c in result["checks"]}
    diffs = []
    for kind, name in want:
        if name not in got:
            diffs.append(f"missing: {name}")
        elif kind == "PASS" and got[name] != "PASS":
            diffs.append(f"{got[name]}: {name}")
    names = {name for _, name in want}
    diffs += [f"extra ({st}): {n}" for n, st in got.items() if n not in names]
    return not diffs and not result.get("aborted"), diffs


results = []
for path in sorted(glob.glob(os.path.join(out, "row*", "result.json"))):
    with open(path, encoding="utf-8") as f:
        res = json.load(f)
    res["matches_expected"], res["differences"] = compare(res, os.path.basename(os.path.dirname(path)))
    results.append(res)
statuses = {}
if os.path.exists(os.path.join(out, "statuses.tsv")):
    for line in open(os.path.join(out, "statuses.tsv")):
        row, rc, secs = line.rstrip("\n").split("\t")
        statuses[row] = (int(rc), int(secs))

_, image = ftlib.run(["docker", "inspect", "-f", "{{.Config.Image}}", ftlib.Cluster.node(1)], timeout=30)
_, version = ftlib.run(["docker", "exec", "-e", "MAX_HEAP_SIZE=128m", ftlib.Cluster.node(1), "nodetool", "version"], timeout=60)
summary = {
    "commit": os.environ.get("FT_COMMIT", "unknown"), "hfs_mode": os.environ.get("FT_HFS_MODE", "container"),
    "project": ftlib.PROJECT, "image": image.strip(), "cassandra": version.strip(),
    "rows": [{"row": r["row"], "passed": r["passed"], "aborted": r["aborted"], "duration_s": r["duration_s"],
              "matches_expected": r["matches_expected"], "differences": r["differences"],
              "failed_checks": [c["name"] for c in r["checks"] if c["status"] == "FAIL"]} for r in results],
    "runner_exit_status": statuses,
}
with open(os.path.join(out, "summary.json"), "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=2)

print("# Three-node failure tests (roadmap row 8.3)\n")
print(f"Commit under test `{summary['commit']}`, hfs in {summary['hfs_mode']} mode, cluster `{summary['project']}` "
      f"(RF 3, `LOCAL_QUORUM`), image `{summary['image']}`, {summary['cassandra']}.\n")
print("Scripts: `docs/Cassandra/failure-tests/cluster/` (README.md says what each row does and expects). "
      "PASS and FAIL are the row's checks; INFO lines are measurements that fail nothing.\n")
print("| Row | Result | Matches expected/ | Time | Differences from expected/ |")
print("| --- | --- | --- | ---: | --- |")
for r in results:
    res = "not run: " + r["aborted"] if r["aborted"] else ("passed" if r["passed"] else "FAILED")
    res = " ".join(res.split()).replace("|", "\\|")  # one table row, even when an abort message has newlines
    diffs = " ".join("; ".join(r["differences"]).split()).replace("|", "\\|") or "none"
    print(f"| {r['row']} | {res} | {'yes' if r['matches_expected'] else 'no'} | {r['duration_s']:.0f} s | {diffs} |")
print()
for r in results:
    print(ftlib.render_row_md(r))
