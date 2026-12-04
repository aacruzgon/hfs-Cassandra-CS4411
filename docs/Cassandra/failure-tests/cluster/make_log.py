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


def load_statuses():
    """{row: (exit status or "not-run", seconds, note)} from statuses.tsv."""
    st = {}
    path = os.path.join(out, "statuses.tsv")
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            row, rc, secs, *note = line.rstrip("\n").split("\t")
            st[row] = (int(rc) if rc.lstrip("-").isdigit() else rc, int(secs), note[0] if note else "")
    return st


def selected_rows():
    """[(row, directory)] of this invocation (run-all.sh's selected.tsv); for an
    OUT_DIR without one, every row directory there, as before."""
    path = os.path.join(out, "selected.tsv")
    if os.path.exists(path):
        return [tuple(line.rstrip("\n").split("\t")) for line in open(path, encoding="utf-8") if line.strip()]
    return [(None, os.path.basename(os.path.dirname(p)))
            for p in sorted(glob.glob(os.path.join(out, "row*", "result.json")))]


def not_run(row, why, secs):
    return {"row": f"row {row}", "passed": False, "aborted": why, "duration_s": float(secs), "checks": [],
            "measures": {}, "matches_expected": False, "differences": [why], "synthetic": True}


statuses = load_statuses()
results = []
for row, row_dir in selected_rows():
    path = os.path.join(out, row_dir, "result.json")
    st = statuses.get(row)
    if st and st[0] == "not-run":
        results.append(not_run(row, st[2] or "not run", 0))
    elif os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            res = json.load(f)
        res["matches_expected"], res["differences"] = compare(res, row_dir)
        results.append(res)
    elif st:
        results.append(not_run(row, f"the row exited {st[0]} without writing its result", st[1]))
    else:
        results.append(not_run(row, "the run stopped before this row finished, or before it started (timeout or cancel)", 0))

rc_i, image = ftlib.run(["docker", "inspect", "-f", "{{.Config.Image}}", ftlib.Cluster.node(1)], timeout=30)
rc_v, version = ftlib.run(["docker", "exec", "-e", "MAX_HEAP_SIZE=128m", ftlib.Cluster.node(1), "nodetool", "version"],
                          timeout=60)
# After the cluster is gone (the CI job's fallback report), say so rather than
# print docker's error as the image.
image = image if rc_i == 0 else "unknown (node 1 not running)"
version = version if rc_v == 0 else "Cassandra version unknown"
summary = {
    "commit": os.environ.get("FT_COMMIT", "unknown"), "hfs_mode": os.environ.get("FT_HFS_MODE", "container"),
    "project": ftlib.PROJECT, "image": image.strip(), "cassandra": version.strip(),
    "rows": [{"row": r["row"], "passed": r["passed"], "aborted": r["aborted"], "duration_s": r["duration_s"],
              "matches_expected": r["matches_expected"], "differences": r["differences"],
              "failed_checks": [c["name"] for c in r["checks"] if c["status"] == "FAIL"]} for r in results],
    "runner_exit_status": {row: list(v) for row, v in statuses.items()},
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
    if r.get("synthetic"):
        print(f"### {r['row']}: not run — {r['aborted']}\n")
    else:
        print(ftlib.render_row_md(r))
