#!/usr/bin/env python3
"""Runs the single-node failure tests and writes the failure-test log (roadmap Step 8's exit
criterion, "failure-test log committed"; section 11, "the failure tests in section 6 as scripts with
expected outputs").

    python3 docs/Cassandra/failure-tests/single/run.py --log failure-test-log.md [--crash-tests]
        [--rows row04,row13,kill9,row14,row14periodic,row15,row15limit]
        [--fresh-node --compose-project P --cql-port N]

Reads the FT_* settings of ftlib.py from the environment. Each row's script runs as its own process,
with the row's own settings below unless the environment sets them; its `check:` and `verdict:` lines
must equal expected/<row>.txt (lines starting with # are comments). `record:` lines are not compared.
`--crash-tests` also runs the in-process crash tests (crash_tests.rs) against FT_CQL first.
`--fresh-node` recreates the Compose project's node with `down -v` and applies the schema first.
Exits 1 if any row fails.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path.insert(0, HERE)
import ftlib  # noqa: E402

ROWS = {
    # Ordered: row 14's batch variant switches the node to `commitlog_sync: batch`, and the periodic one
    # back to the shipped `periodic`, which row 15 needs (and sets if it is not). The periodic variant
    # leaves its cross-table disagreements in its tenant, where only row 15's recorded consistency check
    # still scans them. Row 15 leaves hundreds of thousands of tombstones in its tenants, which every
    # later consistency check would scan, so it runs last, and its limit variant after it.
    "row04": ("row04_concurrent_updates.py", "4", "Concurrent updates", {}),
    "row13": ("row13_restart.py", "13", "Restart", {}),
    "kill9": ("kill9_hfs.py", "1, 2, 5, 6", "Helios killed (random-point kill -9 of hfs)", {}),
    "row14": ("row14_node_kill.py", "14", "Node kill, RF 1, commitlog_sync batch", {"FT_ROW14_SYNC": "batch"}),
    "row14periodic": ("row14_node_kill.py", "14", "Node kill, RF 1, commitlog_sync periodic (recorded)",
                      {"FT_ROW14_RECORD": "1", "FT_ROW14_SYNC": "periodic"}),
    "row15": ("row15_tombstone_pressure.py", "15", "Tombstone pressure, 100 updates/s", {}),
    "row15limit": ("row15_tombstone_pressure.py", "15", "Tombstone pressure past the limit (clean 503)",
                   {"FT_ROW15_LIMIT": "1"}),
}
# Settings an expected/ file's check names depend on, with the value the file holds. Another value
# changes the checks a row prints, so the run is refused rather than failed on a mismatch.
EXPECTED_SETTINGS = {
    "kill9": {"FT_KILLS": "3"},
    "row15": {"FT_RESOURCES": "1000"},
    "row15limit": {"FT_COUNT_BOUND": "30"},
}
CRASH_CMD = (
    "cargo test -p helios-persistence --features cassandra --lib -- backends::cassandra::crash_tests "
    "--nocapture --test-threads 4"
)


def expected_lines(row):
    with open(os.path.join(HERE, "expected", f"{row}.txt")) as f:
        return [l.rstrip("\n") for l in f if l.strip() and not l.startswith("#")]


def sh(cmd, **kw):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True, **kw)


def fresh_node(args, cfg):
    # An argument list, so a Compose file path with a space stays one argument.
    compose = ["docker", "compose", "-p", args.compose_project, "-f",
               os.path.join(REPO, "docker/cassandra/docker-compose.yml")]
    for extra in args.compose_extra:
        compose += ["-f", os.path.abspath(extra)]
    env = dict(os.environ, CASSANDRA_HOST_PORT=str(args.cql_port))
    for step in (compose + ["down", "-v", "--remove-orphans"], compose + ["up", "-d", "--wait", "--wait-timeout", "300"]):
        p = subprocess.run(step, env=env, capture_output=True, text=True)
        if p.returncode != 0:
            sys.exit(f"{ftlib.quote_cmd(step)} failed: {p.stderr}")
    schema = os.path.join(REPO, "docs/Cassandra/schema")
    for cql, ks in (("keyspace-single-node.cql", []), ("schema.cql", ["-k", "helios"])):
        with open(os.path.join(schema, cql)) as f:
            p = subprocess.run(["docker", "exec", "-i", cfg.container, "cqlsh", *ks], stdin=f,
                               capture_output=True, text=True)
        if p.returncode != 0:
            sys.exit(f"applying {cql} failed: {p.stderr}")


def context(cfg):
    ctx = {"date_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())}
    ctx["commit"] = sh("git rev-parse HEAD", cwd=REPO).stdout.strip()
    ctx["dirty"] = bool(sh("git status --porcelain -- crates docs/Cassandra/failure-tests", cwd=REPO).stdout.strip())
    ctx["hfs_bin"] = cfg.hfs_bin
    ctx["cassandra"] = sh(f"docker exec {cfg.container} cqlsh -e 'SELECT release_version FROM system.local'").stdout.split()[2:3]
    ctx["image"] = sh(f"docker inspect -f '{{{{.Config.Image}}}}' {cfg.container}").stdout.strip()
    ctx["host"] = sh("uname -sm").stdout.strip()
    ctx["node_settings"] = ftlib.node_settings(cfg)
    return ctx


def run_crash_tests(cfg, out):
    log = os.path.join(out, f"crash-tests-{cfg.run_id}.log")
    env = dict(os.environ, HFS_TEST_CASSANDRA_URL=cfg.cql)
    started = time.time()
    with open(log, "w") as f:
        p = subprocess.run(os.environ.get("FT_CRASH_CMD", CRASH_CMD), shell=True, env=env, cwd=REPO, stdout=f,
                           stderr=subprocess.STDOUT)
    text = re.sub(r"\x1b\[[0-9;]*m", "", open(log).read())
    tests = re.findall(r"^test (backends::cassandra::crash_tests::\S+) \.\.\. (\w+)", text, re.M)
    summary = re.findall(r"^test result: .*$", text, re.M)
    ok = p.returncode == 0 and tests and all(r == "ok" for _, r in tests)
    return {"pass": bool(ok), "seconds": round(time.time() - started, 1), "tests": tests,
            "summary": summary[-1] if summary else "no test result line", "log": log}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", default=",".join(ROWS))
    ap.add_argument("--log", required=True, help="the failure-test log to write (Markdown); JSON beside it")
    ap.add_argument("--crash-tests", action="store_true")
    ap.add_argument("--fresh-node", action="store_true")
    ap.add_argument("--compose-project")
    ap.add_argument("--cql-port", type=int)
    ap.add_argument("--compose-extra", action="append", default=[],
                    help="another Compose file for --fresh-node, after docker/cassandra/docker-compose.yml")
    args = ap.parse_args()
    rows = [r.strip() for r in args.rows.split(",") if r.strip()]
    if not rows and not args.crash_tests:
        sys.exit("nothing to run: --rows names no row and --crash-tests is not given")
    unknown = [r for r in rows if r not in ROWS]
    if unknown:
        sys.exit(f"unknown rows {unknown}; the rows are {', '.join(ROWS)}")
    # In ROWS' order, whatever the order given: the tombstone rows must run last (see ROWS).
    rows = [r for r in ROWS if r in rows]
    for row in rows:
        for name, value in EXPECTED_SETTINGS.get(row, {}).items():
            if os.environ.get(name, "").strip() not in ("", value):
                sys.exit(f"{row}: expected/{row}.txt holds {name}={value}, and {name}={os.environ[name]} changes "
                         f"its checks; run {ROWS[row][0]} directly for another value")
    # The node may not exist before --fresh-node starts it, so FT_CQL is checked against it after.
    cfg = ftlib.Config(check_node=False)
    if args.fresh_node:
        if not (args.compose_project and args.cql_port):
            sys.exit("--fresh-node needs --compose-project and --cql-port")
        fresh_node(args, cfg)
    cfg.check_node()
    ctx = context(cfg)
    results, crash = [], None
    if args.crash_tests:
        print("== crash tests (crash_tests.rs)", flush=True)
        crash = run_crash_tests(cfg, cfg.out)
        print(f"{crash['summary']}", flush=True)
    for row in rows:
        script, section_row, title, row_env = ROWS[row]
        log_path = os.path.join(cfg.out, f"{row}-{cfg.run_id}.log")
        started = time.time()
        with open(log_path, "w") as log:
            proc = subprocess.Popen([sys.executable, os.path.join(HERE, script)], stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, cwd=REPO,
                                    env={**row_env, **os.environ})
            for line in proc.stdout:
                # Flushed line by line, so CI's console (run.py under tee) shows each row as it runs.
                sys.stdout.write(line)
                sys.stdout.flush()
                log.write(line)
            proc.wait()
        lines = open(log_path).read().splitlines()
        got = [l for l in lines if l.startswith("check: ") or l.startswith("verdict: ")]
        want = expected_lines(row)
        match = got == want
        rec_path = os.path.join(cfg.out, f"{row}-{cfg.run_id}.json")
        rec = json.load(open(rec_path)) if os.path.exists(rec_path) else {}
        results.append({
            "row": row, "section6_row": section_row, "title": title, "script": f"single/{script}",
            "exit": proc.returncode, "matches_expected": match, "pass": proc.returncode == 0 and match,
            "seconds": round(time.time() - started, 1), "measures": rec.get("measures", {}),
            "failed_checks": [c for c in rec.get("checks", []) if not c["pass"]],
            "records": rec.get("records", []),
            "unexpected": [l for l in got if l not in want], "missing": [l for l in want if l not in got],
            "log": log_path,
        })
    write_log(args.log, ctx, cfg, crash, results)
    ok = all(r["pass"] for r in results) and (crash is None or crash["pass"])
    print(f"failure tests: {'PASS' if ok else 'FAIL'}; log {args.log}", flush=True)
    return 0 if ok else 1


def write_log(path, ctx, cfg, crash, results):
    with open(os.path.splitext(path)[0] + ".json", "w") as f:
        json.dump({"context": ctx, "run_id": cfg.run_id, "crash_tests": crash, "rows": results}, f, indent=1)
    L = [f"# Failure-test log, single node ({ctx['date_utc']} UTC)", ""]
    L += [f"- Commit: `{ctx['commit']}`{' (with local changes)' if ctx['dirty'] else ''}",
          f"- Cassandra: {' '.join(ctx['cassandra'])}, image `{ctx['image']}`",
          f"- Node settings at the start: {', '.join(f'`{k}` {v}' for k, v in ctx['node_settings'].items())} "
          "(row 14 switches `commitlog_sync`; each row's `commitlog_sync` measure says what it ran on)",
          f"- hfs: `{ctx['hfs_bin']}`", f"- Host: {ctx['host']}", f"- Run id: `{cfg.run_id}`", ""]
    L += ["| Section 6 row | Test | Result | Seconds |", "| --- | --- | --- | ---: |"]
    if crash:
        L.append(f"| 1, 2, 4, 5, 6, 7, 8, 10 (in process) | `crash_tests.rs` ({len(crash['tests'])} tests) | "
                 f"{'pass' if crash['pass'] else 'FAIL'} | {crash['seconds']} |")
    for r in results:
        broken = sum(not c["held"] for c in r["records"])
        noted = f", {broken} recorded {'property' if broken == 1 else 'properties'} broken" if broken else ""
        L.append(f"| {r['section6_row']} {r['title']} | `{r['script']}` (`{r['row']}`) | "
                 f"{'pass' if r['pass'] else 'FAIL'}{noted} | {r['seconds']} |")
    L.append("")
    if crash:
        L += ["## In-process crash tests", "", f"`{crash['summary']}`", ""]
        L += [f"- `{name}`: {result}" for name, result in crash["tests"]]
        L.append("")
    for r in results:
        L += [f"## {r['row']}: {r['title']} (section 6 row {r['section6_row']})", ""]
        L.append(f"Exit {r['exit']}; output {'matches' if r['matches_expected'] else 'DIFFERS FROM'} `expected/{r['row']}.txt`.")
        for c in r["failed_checks"]:
            L.append(f"- Failed: {c['name']}: {c['detail']}")
        for l in r["unexpected"]:
            L.append(f"- Not expected: `{l}`")
        for l in r["missing"]:
            L.append(f"- Expected but missing: `{l}`")
        if r["records"]:
            L += ["", "Recorded, not checked (never fails the row):", ""]
            L += [f"- {c['name']}: {'held' if c['held'] else 'BROKEN'}{(' (' + str(c['detail'])[:300] + ')') if c['detail'] and not c['held'] else ''}"
                  for c in r["records"]]
        L += ["", "| Measure | Value |", "| --- | --- |"]
        for k, v in r["measures"].items():
            L.append(f"| {k} | `{json.dumps(v)[:600]}` |")
        L.append("")
    with open(path, "w") as f:
        f.write("\n".join(L))


if __name__ == "__main__":
    sys.exit(main())
