#!/usr/bin/env python3
"""Shared helpers for the three-node failure tests (roadmap row 8.3).

Python 3.9 or later, standard library only. Every row script imports this
module; none of them changes code that builds into hfs. They drive:

- the cluster, through docker (stop, kill, start, pause, network disconnect)
  and each node's own nodetool and cqlsh (docker exec, so the runner's
  rootless Docker needs no route to the nodes' addresses);
- a running hfs, through its REST API only (HFS_URL).

Environment (README.md, "Settings"):

  FT_PROJECT          Compose project of the cluster. Default: THREE_NODE_PROJECT,
                      else hfs-ft-cluster. Containers are <project>-cassandra-N-1.
  FT_SUBNET_PREFIX    The cluster network's /24 prefix. Default:
                      CASSANDRA_CLUSTER_SUBNET_PREFIX, else 10.59.143.
  HFS_URL             The hfs under test. Default http://127.0.0.1:<FT_HFS_PORT>
                      (29645 when FT_HFS_PORT is unset).
  FT_SWEEPER_WAIT_S   How long a row waits for the sweeper to finish what a
                      fault left (poll + grace + margin). Default 45, for hfs's
                      defaults (poll 5 s, grace 30 s).
  FT_RUN_ID           Suffix for tenant names. Default: the time.
  FT_EXPECT_NODES     3. 1 only for a dry run of a row's REST logic on one node.

Every row writes, under its --out directory: timeline.log, requests.jsonl
(one line per HTTP request), result.json (checks, measures, notes) and
result.md. A row exits 0 when every check passed, 1 when one failed, and 2
when it could not run (the cluster or hfs not ready).
"""

import datetime
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

PROJECT = os.environ.get("FT_PROJECT") or os.environ.get("THREE_NODE_PROJECT") or "hfs-ft-cluster"
SUBNET = os.environ.get("FT_SUBNET_PREFIX") or os.environ.get("CASSANDRA_CLUSTER_SUBNET_PREFIX") or "10.59.143"
# start-hfs.sh listens on FT_HFS_PORT; the rows follow it unless HFS_URL is set.
HFS_URL = (os.environ.get("HFS_URL") or f"http://127.0.0.1:{os.environ.get('FT_HFS_PORT') or 29645}").rstrip("/")
SWEEPER_WAIT_S = float(os.environ.get("FT_SWEEPER_WAIT_S") or 45)
RUN_ID = os.environ.get("FT_RUN_ID") or time.strftime("%m%d%H%M%S")
IDENT_SYSTEM = "urn:hfs-failure-tests"
# Only for a dry run of a script's REST logic on one node (README.md, "Dry
# run"): every fault row needs three.
NODE_COUNT = int(os.environ.get("FT_EXPECT_NODES") or 3)
NODES = tuple(range(1, NODE_COUNT + 1))


class NotReady(Exception):
    """The cluster or hfs is not in the state a row starts from."""


def now():
    return time.time()


# --------------------------------------------------------------------------
# Report


class Report:
    """Checks, measures and notes of one row, and its files."""

    def __init__(self, row, title, out, expected):
        self.row, self.title, self.out, self.expected = row, title, out, expected
        os.makedirs(out, exist_ok=True)
        self.t0 = now()
        self.checks, self.measures, self.notes, self.events = [], {}, [], []
        self.writes = []  # {tenant, id, t0, t1 (epoch s), status} of every PUT and DELETE, for the known gap
        self._lock = threading.Lock()
        # One run per directory: a row reads its requests.jsonl back with times
        # relative to this run's start, so a rerun into the same --out starts
        # every file afresh, and an earlier result cannot outlive a run that
        # stops before writing its own.
        for name in os.listdir(out):
            if name in ("result.json", "result.md") or ("-own-copy-" in name and name.endswith(".txt")):
                os.remove(os.path.join(out, name))
        self._timeline = open(os.path.join(out, "timeline.log"), "w", encoding="utf-8")
        self._requests = open(os.path.join(out, "requests.jsonl"), "w", encoding="utf-8")
        self.log(f"=== {row}: {title} (project {PROJECT}, hfs {HFS_URL}, run {RUN_ID})")

    def rel(self, t=None):
        return round((t if t is not None else now()) - self.t0, 3)

    def log(self, msg):
        line = f"{time.strftime('%H:%M:%S', time.gmtime())} +{self.rel():8.2f}s {msg}"
        with self._lock:
            print(line, flush=True)
            if not self._timeline.closed:  # a step after finish() still reaches stdout
                self._timeline.write(line + "\n")
                self._timeline.flush()

    def event(self, name, **fields):
        """A fault or recovery step, with its time, for the phases below."""
        e = {"event": name, "t": self.rel(), **fields}
        self.events.append(e)
        self.log(f"EVENT {name} {json.dumps(fields) if fields else ''}")
        return e["t"]

    def request(self, resp, **fields):
        rec = {"t0": self.rel(resp.t0), "t1": self.rel(resp.t1), "method": resp.method,
               "path": resp.path, "tenant": resp.tenant, "status": resp.status,
               "version": resp.version, **fields}
        if resp.error:
            rec["error"] = resp.error
        with self._lock:
            self._requests.write(json.dumps(rec) + "\n")
            if resp.method in ("PUT", "DELETE"):
                self.writes.append({"tenant": resp.tenant, "id": fields.get("id") or resp.path.rsplit("/", 1)[-1],
                                    "t0": resp.t0, "t1": resp.t1, "status": resp.status})
        return rec

    def requests_snapshot(self):
        """Every request recorded so far, as requests.jsonl holds them: the
        file is flushed under the report's lock first, so a record still in
        the write buffer is not missed. Call it once the load that records
        requests has stopped (UpdateLoad.stop, stop_threads)."""
        with self._lock:
            self._requests.flush()
            with open(os.path.join(self.out, "requests.jsonl"), encoding="utf-8") as f:
                return [json.loads(ln) for ln in f if ln.strip()]

    def check(self, name, ok, detail="", level="check"):
        """level 'check' fails the row when not ok; 'info' never does."""
        status = "PASS" if ok else ("FAIL" if level == "check" else "INFO")
        self.checks.append({"name": name, "status": status, "level": level, "detail": detail})
        self.log(f"{status} {name}{': ' + detail if detail else ''}")
        return ok

    def measure(self, key, value):
        self.measures[key] = value
        self.log(f"MEASURE {key} = {json.dumps(value)}")

    def note(self, text):
        self.notes.append(text)
        self.log(f"NOTE {text}")

    def finish(self, aborted=None):
        failed = [c for c in self.checks if c["status"] == "FAIL"]
        result = {
            "row": self.row, "title": self.title, "expected": self.expected,
            "project": PROJECT, "hfs_url": HFS_URL, "run_id": RUN_ID,
            "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.t0)),
            "duration_s": self.rel(), "aborted": aborted,
            "passed": not failed and not aborted,
            "checks": self.checks, "measures": self.measures, "notes": self.notes, "events": self.events,
        }
        with open(os.path.join(self.out, "result.json"), "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
        with open(os.path.join(self.out, "result.md"), "w", encoding="utf-8") as f:
            f.write(render_row_md(result))
        verdict = "ABORTED: " + aborted if aborted else ("PASSED" if not failed else f"FAILED ({len(failed)} checks)")
        self.log(f"=== {self.row} {verdict}")
        self._timeline.close()
        self._requests.close()
        if aborted:
            return 2
        return 1 if failed else 0


def render_row_md(r):
    verdict = ("not run: " + " ".join(r["aborted"].split())) if r.get("aborted") else ("passed" if r["passed"] else "FAILED")
    lines = [f"### {r['row']}: {r['title']} — {verdict}", "",
             f"Expected (roadmap section 6): {r['expected']}", "",
             f"Started {r['started_utc']}, {r['duration_s']:.0f} s, project `{r['project']}`, run `{r['run_id']}`.", "",
             "| Check | Result | Detail |", "| --- | --- | --- |"]
    for c in r["checks"]:
        detail = str(c["detail"]).replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {c['name']} | {c['status']} | {detail} |")
    if r["measures"]:
        lines += ["", "| Measure | Value |", "| --- | --- |"]
        for k, v in r["measures"].items():
            lines.append(f"| {k} | `{json.dumps(v)}` |")
    if r["events"]:
        lines += ["", "Events (seconds from the row's start): " + "; ".join(
            f"{e['event']} at {e['t']:.1f}" for e in r["events"])]
    for n in r["notes"]:
        lines += ["", "Note: " + n]
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------
# Cluster


def run(args, timeout=120, stdin=None):
    """(exit status, stdout+stderr). 124 on timeout, 127 when not found."""
    try:
        p = subprocess.run(args, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           timeout=timeout, text=True)
        return p.returncode, p.stdout
    except subprocess.TimeoutExpired as e:
        out = e.stdout.decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
        return 124, out
    except FileNotFoundError as e:
        return 127, str(e)


class Cluster:
    def __init__(self, report=None):
        self.r = report

    def log(self, msg):
        if self.r:
            self.r.log(msg)
        else:
            print(msg, flush=True)

    @staticmethod
    def node(n):
        return f"{PROJECT}-cassandra-{n}-1"

    @staticmethod
    def ip(n):
        return f"{SUBNET}.1{n}"

    @staticmethod
    def network():
        return f"{PROJECT}_cluster"

    def nodetool(self, n, *args, timeout=180):
        return run(["docker", "exec", "-e", "MAX_HEAP_SIZE=128m", self.node(n), "nodetool", *args], timeout=timeout)

    def cql(self, n, statements, timeout=120, host=None):
        """cqlsh on node n (its own coordinator, or host), statements on stdin."""
        args = ["docker", "exec", "-i", self.node(n), "cqlsh", "--request-timeout", "60", "-k", "helios"]
        if host:
            args.append(host)
        return run(args, timeout=timeout, stdin=statements)

    def select_json(self, n, query, consistency="LOCAL_QUORUM", timeout=120):
        """Rows of a SELECT JSON as dicts. Raises RuntimeError on any error."""
        rc, out = self.cql(n, f"CONSISTENCY {consistency};\nPAGING OFF;\n{query}\n", timeout=timeout)
        if rc != 0 or "Error" in out or "Exception" in out or "NoHostAvailable" in out:
            raise RuntimeError(f"cqlsh on node {n} exited {rc}: {out.strip()[:400]}")
        rows = []
        for line in out.splitlines():
            s = line.strip()
            if s.startswith("{") and s.endswith("}"):
                rows.append(json.loads(s))
        m = [line for line in out.splitlines() if line.strip().endswith("rows)") or line.strip().endswith("row)")]
        if m:
            want = int(m[-1].strip().lstrip("(").split()[0])
            if want != len(rows):
                raise RuntimeError(f"cqlsh printed {want} rows, parsed {len(rows)}")
        return rows

    def status(self, from_n=1):
        """{ip: 'UN'|'DN'|...} as node from_n sees the ring; {} on failure."""
        rc, out = self.nodetool(from_n, "status", timeout=60)
        if rc != 0:
            return {}
        seen = {}
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 2 and len(parts[0]) == 2 and parts[0][0] in "UD" and parts[1].count(".") == 3:
                seen[parts[1]] = parts[0]
        return seen

    def wait_state(self, n_target, state, from_n=1, timeout=180):
        """Seconds until from_n reports node n_target in state, or None."""
        start = now()
        while now() - start < timeout:
            if self.status(from_n).get(self.ip(n_target)) == state:
                return round(now() - start, 1)
            time.sleep(1)
        return None

    def wait_all_un(self, views=(1,), timeout=300):
        start = now()
        while now() - start < timeout:
            if all(sum(1 for s in self.status(v).values() if s == "UN") == NODE_COUNT for v in views):
                return round(now() - start, 1)
            time.sleep(2)
        return None

    def docker(self, action, n, *extra, timeout=120):
        rc, out = run(["docker", action, *extra, self.node(n)], timeout=timeout)
        self.log(f"docker {action} {' '.join(extra)} {self.node(n)}: exit {rc} {out.strip()[:200]}")
        return rc == 0

    def running(self, n):
        rc, out = run(["docker", "inspect", "-f", "{{.State.Running}} {{.State.Paused}}", self.node(n)], timeout=30)
        return rc == 0 and out.strip() == "true false"

    def wait_healthy(self, n, timeout=360):
        start = now()
        while now() - start < timeout:
            rc, out = run(["docker", "inspect", "-f", "{{.State.Health.Status}}", self.node(n)], timeout=30)
            if out.strip() == "healthy":
                return round(now() - start, 1)
            time.sleep(2)
        return None

    def start_and_wait(self, n):
        """docker start, healthcheck, then UN from node n and from a peer."""
        t = now()
        self.docker("start", n)
        healthy = self.wait_healthy(n)
        peer = 1 if n != 1 else 2
        un = self.wait_all_un(views=(n, peer))
        self.log(f"node {n} healthy after {healthy} s, three UN after {round(now() - t, 1)} s")
        return healthy is not None and un is not None

    def disconnect(self, n):
        rc, out = run(["docker", "network", "disconnect", self.network(), self.node(n)], timeout=60)
        self.log(f"docker network disconnect {self.network()} {self.node(n)}: exit {rc} {out.strip()[:200]}")
        return rc == 0

    def connect(self, n):
        """Back on the network at its own address (--ip), as README.md says."""
        rc, out = run(["docker", "network", "connect", "--ip", self.ip(n), self.network(), self.node(n)], timeout=60)
        self.log(f"docker network connect --ip {self.ip(n)} {self.network()} {self.node(n)}: exit {rc} {out.strip()[:200]}")
        return rc == 0

    def connected(self, n):
        rc, out = run(["docker", "inspect", "-f", "{{json .NetworkSettings.Networks}}", self.node(n)], timeout=30)
        return rc == 0 and self.network() in out

    def heal_all(self):
        """Whatever a row left: unpause, reconnect, start every node; wait for three UN."""
        for n in NODES:
            run(["docker", "unpause", self.node(n)], timeout=60)
            if not self.connected(n):
                self.connect(n)
            if not self.running(n):
                self.docker("start", n)
        for n in NODES:
            self.wait_healthy(n)
        return self.wait_all_un(views=NODES) is not None

    def repair(self, n, *args):
        t = now()
        rc, out = self.nodetool(n, "repair", *args, "helios", timeout=1800)
        took = round(now() - t, 1)
        self.log(f"nodetool repair {' '.join(args)} helios on node {n}: exit {rc} in {took} s; {out.strip().splitlines()[-1:] if out.strip() else ''}")
        return rc == 0, took

    def pending_intents(self, tenant, n=1):
        rows = self.select_json(n, "SELECT JSON resource_type, id, version_id, write_id, "
                                   "toUnixTimestamp(enqueued_at) AS enqueued_ms FROM pending_index_writes "
                                   f"WHERE tenant_id = '{tenant}' ALLOW FILTERING;", consistency="QUORUM")
        return rows

    def version_write_ids(self, tenant, rtype, rid, n=1):
        """{version_id: write_id} of every stored version of a resource, at QUORUM."""
        rows = self.select_json(n, "SELECT JSON version_id, write_id FROM resource_versions WHERE "
                                   f"tenant_id = '{tenant}' AND resource_type = '{rtype}' AND id = '{rid}';",
                                consistency="QUORUM")
        return {row["version_id"]: row.get("write_id") for row in rows}

    def wait_no_intents(self, tenant, timeout):
        """Polls until no intent of tenant is left; (seconds or None, last rows)."""
        start, rows = now(), None
        while True:
            try:
                rows = self.pending_intents(tenant)
            except RuntimeError as e:
                self.log(f"intents read failed: {e}")
                rows = None
            if rows == []:
                return round(now() - start, 1), rows
            if now() - start > timeout:
                return None, rows
            time.sleep(5)

    def resources_at_all(self, tenant, rtype, ids, n=1):
        """{id: row} from resources at ALL (version_id, deleted_at, writetime)."""
        found = {}
        ids = list(ids)
        for i in range(0, len(ids), 50):
            chunk = ", ".join(f"'{x}'" for x in ids[i:i + 50])
            q = (f"SELECT JSON id, version_id, toUnixTimestamp(deleted_at) AS deleted_at, WRITETIME(version_id) AS w "
                 f"FROM resources WHERE tenant_id = '{tenant}' AND resource_type = '{rtype}' AND id IN ({chunk});")
            for row in self.select_json(n, q, consistency="ALL"):
                found[row["id"]] = row
        return found

    def deletions_in_sstables(self, n, table, keys):
        """{key: True when a deletion appears in its partition, False when the
        partition has none, None when no sstable holds it}, from sstabledump of
        every sstable of helios.<table> on node n, after a flush. When the
        flush, the listing or any sstable's dump fails, the scan is incomplete
        and every key is "incomplete: <why>" instead: a file not read may hold
        the deletion, so neither False nor None may be reported then."""
        rc, out = self.nodetool(n, "flush", "helios", table)
        if rc != 0:
            return {k: f"incomplete: flush exited {rc}" for k in keys}
        rc, files = run(["docker", "exec", self.node(n), "sh", "-c", f"ls /var/lib/cassandra/data/helios/{table}-*/*-Data.db"])
        if rc != 0:
            return {k: f"incomplete: listing exited {rc}" for k in keys}
        found = {k: None for k in keys}
        for path in files.split():
            rc, dump = run(["docker", "exec", "-e", "MAX_HEAP_SIZE=128m", self.node(n),
                            "/opt/cassandra/tools/bin/sstabledump", path], timeout=180)
            try:
                if rc != 0:
                    raise ValueError(f"exit {rc}")
                parts = json.loads(dump[dump.index("["):])
            except ValueError as e:
                self.log(f"sstabledump {path}: unreadable ({e}; {dump[:200]})")
                return {k: f"incomplete: sstabledump of {path} failed ({e})" for k in keys}
            for p in parts:
                key = json.dumps((p.get("partition") or {}).get("key", ""))
                for k in keys:
                    if f'"{k}"' in key:
                        found[k] = bool(found[k]) or ("deletion_info" in json.dumps(p))
        return found

    def sjk_count(self, n, bean, field):
        rc, out = self.nodetool(n, "sjk", "mx", "-mg", "-b", bean, "-f", field, timeout=60)
        for line in reversed(out.splitlines()):
            if line.strip().isdigit():
                return int(line.strip())
        return None

    def batches_replayed(self, n):
        return self.sjk_count(n, "org.apache.cassandra.db:type=BatchlogManager", "TotalBatchesReplayed")

    def table_option(self, table, option):
        rows = self.select_json(1, f"SELECT JSON {option} FROM system_schema.tables WHERE keyspace_name = 'helios' AND table_name = '{table}';",
                                consistency="ONE")
        return rows[0][option] if rows else None

    @staticmethod
    def schema_versions(describecluster):
        """[(schema version, [addresses])] from nodetool describecluster: only
        the "Schema versions:" section, which ends at the next line that is not
        indented ("Stats for all nodes:"). Cassandra 5.0.9 prints a blank line
        after each version, and later a "Database versions:" list in the same
        bracketed form (DescribeCluster.java), neither of which is a schema
        version. An unreachable node is listed under the version UNREACHABLE."""
        found, inside = [], False
        for line in describecluster.splitlines():
            if line.strip() == "Schema versions:":
                inside = True
                continue
            if inside and line.strip() and not line[0].isspace():
                break
            if inside and ": [" in line:
                version, rest = line.strip().split(": [", 1)
                found.append((version, [x.strip() for x in rest.rstrip("]").split(",") if x.strip()]))
        return found

    def schema_agreement(self, timeout=120):
        """True once node 1 reports one schema version held by every node."""
        start = now()
        while now() - start < timeout:
            rc, out = self.nodetool(1, "describecluster", timeout=60)
            versions = self.schema_versions(out) if rc == 0 else []
            if len(versions) == 1 and versions[0][0] != "UNREACHABLE" and len(versions[0][1]) == NODE_COUNT:
                return True
            time.sleep(2)
        self.log(f"no schema agreement after {timeout} s: {versions}")
        return False

    # ---- Schema changes, judged by system_schema ---------------------------

    def alter_table(self, table, option, value, timeout=120):
        """ALTER TABLE helios.<table> WITH <option> = <value>; (applied, cqlsh exit).

        Applied is read back from system_schema on node 1, not taken from
        cqlsh's exit status: with a node down, cqlsh applies the change and
        exits 2 with only "Warning: schema version mismatch detected", and a
        harmless warning must not stop a row, nor a failed ALTER pass one.
        """
        lit = f"'{value}'" if isinstance(value, str) else str(value)
        rc, out = self.cql(1, f"ALTER TABLE {table} WITH {option} = {lit};\n", timeout=timeout)
        got, start = None, now()
        while now() - start < 30:
            try:
                got = self.table_option(table, option)
            except RuntimeError as e:
                self.log(f"system_schema read failed: {e}")
            if got == value:
                break
            time.sleep(1)
        tail = " ".join(out.strip().splitlines()[-2:])[:200]
        self.log(f"ALTER TABLE {table} WITH {option} = {lit}: cqlsh exit {rc} ({tail or 'no output'}); "
                 f"system_schema.tables on node 1 reads {got!r}")
        return got == value, rc

    # ---- Hints ---------------------------------------------------------------
    #
    # nodetool truncatehints does not lose a hint that was just written: it
    # deletes only the hint files queued for dispatch (HintsCatalog.deleteAllHints:
    # "Will not delete the files that are currently being dispatched, or written
    # to"), while a new hint sits in the write buffer (flushed every
    # hints_flush_period, 10 s) and in the file still open for its target, which
    # is closed and dispatched once the target is alive (HintsDispatchTrigger).
    # So a row that needs a replica to miss a write turns hinted handoff off on
    # the coordinators before the write (nodetool disablehandoff: shouldHint()
    # is false, so no hint is written at all) and on again after the setup is
    # read; and it shows the miss from the hint counter, the delivery log lines
    # and the replica's own copy, not from listpendinghints (empty while those
    # files existed).

    def handoff(self, n, enable):
        """nodetool enablehandoff / disablehandoff on node n; True only when
        statushandoff itself succeeds and says so explicitly: a status that
        failed or says neither confirms nothing, either way."""
        rc, out = self.nodetool(n, "enablehandoff" if enable else "disablehandoff", timeout=60)
        rc2, st = self.nodetool(n, "statushandoff", timeout=60)
        said = "not running" if "not running" in st else ("running" if "is running" in st else None)
        self.log(f"node {n}: {'enable' if enable else 'disable'}handoff exit {rc}; statushandoff exit {rc2}: "
                 f"{st.strip()[:120]}")
        return rc == 0 and rc2 == 0 and said == ("running" if enable else "not running")

    def total_hints(self, n):
        """StorageMetrics TotalHints on node n: hints written since it started."""
        return self.sjk_count(n, "org.apache.cassandra.metrics:type=Storage,name=TotalHints", "Count")

    def hint_files(self, n):
        """Node n's hints directory listing (names and sizes), for the record."""
        rc, out = run(["docker", "exec", self.node(n), "sh", "-c",
                       "ls -l --time-style=+%s /opt/cassandra/data/hints/ 2>&1 || ls -l /var/lib/cassandra/hints/ 2>&1"],
                      timeout=30)
        return [ln for ln in out.splitlines() if ln.endswith(".hints") or ln.endswith(".crc32")]

    def log_mark(self, n):
        """Lines in node n's system.log now; log_since reads what comes after."""
        rc, out = run(["docker", "exec", self.node(n), "sh", "-c", "wc -l < /opt/cassandra/logs/system.log"], timeout=30)
        return int(out.strip()) if rc == 0 and out.strip().isdigit() else 0

    def log_since(self, n, mark, needle):
        """Lines of node n's system.log after mark that hold needle; [] when
        none does (grep's exit 1), None when the log could not be read (docker
        exec failed, no readable file, or grep's exit 2), which a caller must
        not take for "no line"."""
        script = ('f=/opt/cassandra/logs/system.log; [ -r "$f" ] || exit 3; '
                  f"tail -n +{mark + 1} \"$f\" | grep -F '{needle}'; s=$?; [ \"$s\" -le 1 ] || exit \"$s\"")
        rc, out = run(["docker", "exec", self.node(n), "sh", "-c", script], timeout=60)
        if rc != 0:
            return None
        return [ln.strip() for ln in out.splitlines() if ln.strip()]

    _DELIVERY = re.compile(r"hinted handoff of file [0-9a-f-]{36}-(\d+)-\d+\.hints to endpoint /([0-9.]+)")

    def hint_deliveries(self, n, mark, include_partial=False):
        """[(file created, epoch ms; target address; log line)] of the hint files
        node n delivered since mark ("Finished hinted handoff of file ...").
        Cassandra logs a dispatch that stopped part way with the same words
        and ", partially" at the end (HintsDispatchExecutor, 5.0.9): that is
        not a delivery, and the file is dispatched again later. With
        include_partial, those count too: for "nothing was delivered", any
        hint that reached the target counts. None when node n's log could not
        be read: unknown, never "no delivery"."""
        lines = self.log_since(n, mark, "hinted handoff of file")
        if lines is None:
            return None
        found = []
        for line in lines:
            m = self._DELIVERY.search(line)
            if m and (include_partial or not line.rstrip().endswith(", partially")):
                found.append((int(m.group(1)), m.group(2), line[:300]))
        return found

    # ---- A node's own copy (a read that node n serves itself) --------------

    def own_copy(self, n, query, save_to=None, attempts=8):
        """Rows of a SELECT JSON as node n's own replica holds them: (rows, local).

        cqlsh on node n is its own coordinator (it connects only to its host),
        but at ONE the coordinator may still use another replica's answer: the
        traces of rejected attempts show node n executing the read and then
        sending a READ_REQ to another node about 2 ms later, which looks like
        speculative retry rather than the dynamic snitch. Either way, the
        query runs traced, and its answer counts as node
        n's own only when the trace shows no read sent elsewhere and node n
        executing the query itself; otherwise it is retried. Each attempt's
        output, trace included, is appended to save_to.
        """
        rows, local = None, False
        for k in range(attempts):
            rc, out = self.cql(n, f"CONSISTENCY ONE;\nTRACING ON;\n{query}\n")
            if save_to:
                with open(save_to, "a", encoding="utf-8") as f:
                    f.write(f"===== node {n}, attempt {k + 1}, exit {rc}\n{out}\n")
            rows = []
            for line in out.splitlines():
                s = line.strip()
                if s.startswith("{") and s.endswith("}"):
                    rows.append(json.loads(s))
            sent, executed, sources = False, False, set()
            for line in out.splitlines():
                parts = [p.strip() for p in line.split("|")]
                if len(parts) < 4 or parts[2].count(".") != 3:
                    continue
                activity, source = parts[0], parts[2]
                sources.add(source)
                if ("reading data from" in activity or "reading digest from" in activity
                        or ("message to /" in activity and "READ" in activity)):
                    sent = True
                if "single-partition query" in activity and source == self.ip(n):
                    executed = True
            # Served by node n: it executed the read, sent no read elsewhere,
            # and no other node took part in the traced session.
            local = rc == 0 and executed and not sent and sources == {self.ip(n)}
            if local:
                break
            time.sleep(1)
        return rows, local

    _LOCAL_READ = re.compile(r"Read (\d+) live rows and (\d+) tombstone cells")

    def own_live(self, n, query, save_to=None, attempts=8):
        """Whether node n's own replica holds the one row a query names: (held, how), held None if not shown.

        Taken from the query trace's "Read N live rows and M tombstone cells"
        event that node n logged for its own local read. That event is node
        n's own copy even when its coordinator also asked another replica:
        speculative retry (the table's default 99p) fires when a read is slow,
        as it often is on a node just unpaused, and the other replica's read
        logs its own event from its own address. Unlike own_copy, this does
        not need the whole session to stay on node n. An attempt with no such
        event from node n (the data read went elsewhere) is retried. Each
        attempt's output, trace included, is appended to save_to."""
        for k in range(attempts):
            rc, out = self.cql(n, f"CONSISTENCY ONE;\nTRACING ON;\n{query}\n")
            if save_to:
                with open(save_to, "a", encoding="utf-8") as f:
                    f.write(f"===== node {n}, attempt {k + 1}, exit {rc}\n{out}\n")
            mine, others = [], set()
            for line in out.splitlines():
                parts = [p.strip() for p in line.split("|")]
                if len(parts) < 4 or parts[2].count(".") != 3:
                    continue
                m = self._LOCAL_READ.search(parts[0])
                if m and parts[2] == self.ip(n):
                    mine.append(int(m.group(1)))
                elif parts[2] != self.ip(n):
                    others.add(parts[2])
            if rc == 0 and len(mine) == 1:
                how = "node n alone" if not others else f"node n's own read event (also asked {sorted(others)})"
                return mine[0] > 0, how
            time.sleep(1)
        return None, None


# --------------------------------------------------------------------------
# hfs


class Resp:
    __slots__ = ("method", "path", "tenant", "status", "headers", "body", "json", "t0", "t1", "error")

    @property
    def version(self):
        etag = (self.headers or {}).get("etag", "")
        if etag.startswith('W/"') and etag.endswith('"'):
            v = etag[3:-1]
            return int(v) if v.isdigit() else None
        if isinstance(self.json, dict):
            v = (self.json.get("meta") or {}).get("versionId")
            if v and str(v).isdigit():
                return int(v)
        return None

    @property
    def ok(self):
        return 200 <= self.status < 300


class Hfs:
    def __init__(self, report=None, base=HFS_URL, timeout=40):
        self.r, self.base, self.timeout = report, base, timeout

    def request(self, method, path, tenant=None, body=None, headers=None, timeout=None, **record):
        resp = Resp()
        resp.method, resp.path, resp.tenant = method, path, tenant
        resp.headers, resp.body, resp.json, resp.error = {}, b"", None, None
        h = {"Accept": "application/fhir+json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            h["Content-Type"] = "application/fhir+json"
        if tenant:
            h["X-Tenant-ID"] = tenant
        h.update(headers or {})
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        resp.t0 = now()
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as f:
                resp.status, resp.body = f.status, f.read()
                resp.headers = {k.lower(): v for k, v in f.headers.items()}
        except urllib.error.HTTPError as e:
            resp.status = e.code
            resp.headers = {k.lower(): v for k, v in (e.headers or {}).items()}
            try:
                resp.body = e.read()
            except Exception:  # noqa: BLE001 - a body cut off is still an answer
                resp.body = b""
        except Exception as e:  # noqa: BLE001 - no answer at all
            resp.status, resp.error = 0, f"{type(e).__name__}: {e}"
        resp.t1 = now()
        if resp.body:
            try:
                resp.json = json.loads(resp.body)
            except ValueError:
                resp.json = None
        if self.r:
            self.r.request(resp, **record)
        return resp

    def wait_ready(self, timeout=180):
        start = now()
        while now() - start < timeout:
            if self.request("GET", "/metadata", timeout=5).status == 200:
                return True
            time.sleep(2)
        return False

    # Resources: a Patient whose one identifier carries the value under test.

    @staticmethod
    def patient(value, rid=None):
        res = {"resourceType": "Patient", "active": True,
               "identifier": [{"system": IDENT_SYSTEM, "value": value}]}
        if rid:
            res["id"] = rid
        return res

    @staticmethod
    def ident(res_json):
        try:
            for i in res_json.get("identifier", []):
                if i.get("system") == IDENT_SYSTEM:
                    return i.get("value")
        except AttributeError:
            pass
        return None

    def create(self, tenant, value, **rec):
        resp = self.request("POST", "/Patient", tenant, self.patient(value), op="create", **rec)
        rid = resp.json.get("id") if resp.status == 201 and isinstance(resp.json, dict) else None
        return resp, rid

    def put(self, tenant, rid, value, if_match=None, **rec):
        headers = {"If-Match": f'W/"{if_match}"'} if if_match is not None else None
        return self.request("PUT", f"/Patient/{rid}", tenant, self.patient(value, rid), headers, op="update", id=rid, **rec)

    def get(self, tenant, rid, **rec):
        return self.request("GET", f"/Patient/{rid}", tenant, op="read", id=rid, **rec)

    def vread(self, tenant, rid, v, **rec):
        return self.request("GET", f"/Patient/{rid}/_history/{v}", tenant, op="vread", id=rid, **rec)

    def vread_settled(self, tenant, rid, v, deadline, **rec):
        """vread of a version known to exist, retried while it answers 404
        until a shared deadline (a SettleDeadline). A write whose outcome was
        unknown (504) may have applied without its version row, which the
        sweeper writes: section 6's "CAS then crash" row, "vread of N+1 is 404
        if the kill came before step 4, and correct after the sweep". The
        deadline is shared by every vread of a round or of a final check, and
        starts at its first 404, so a vread that never settles (a regression)
        costs one sweeper wait per round or check, not one per version.
        (resp, seconds this call waited.)"""
        t0 = now()
        resp = self.vread(tenant, rid, v, **rec)
        while resp.status == 404 and deadline.left() > 0:
            time.sleep(min(2, max(deadline.left(), 0.1)))
            # A retry starts only inside the budget, waits no longer than what
            # is left of it, and an answer that comes after it does not count:
            # the 404 stands.
            left = deadline.left()
            if left <= 0:
                break
            retry = self.request("GET", f"/Patient/{rid}/_history/{v}", tenant, timeout=left,
                                 op="vread", id=rid, retry=True, **rec)
            if now() > deadline.until:
                break
            resp = retry
        return resp, (round(now() - t0, 1) if now() - t0 > 0.5 else 0)

    def delete(self, tenant, rid, **rec):
        return self.request("DELETE", f"/Patient/{rid}", tenant, op="delete", id=rid, **rec)

    def search_ident(self, tenant, value, **rec):
        """(resp, [(id, identifier value, versionId)]) for identifier=system|value."""
        q = urllib.request.quote(f"{IDENT_SYSTEM}|{value}", safe="")
        resp = self.request("GET", f"/Patient?identifier={q}&_count=50", tenant, op="search", value=value, **rec)
        hits = []
        if resp.status == 200 and isinstance(resp.json, dict):
            for e in resp.json.get("entry", []) or []:
                if (e.get("search") or {}).get("mode") == "outcome":
                    continue  # an OperationOutcome; preflight refuses a server that ignores identifier
                res = e.get("resource") or {}
                hits.append((res.get("id"), self.ident(res), (res.get("meta") or {}).get("versionId")))
        return resp, hits

    def count(self, tenant, **rec):
        resp = self.request("GET", "/Patient?_summary=count", tenant, op="count", **rec)
        total = resp.json.get("total") if resp.status == 200 and isinstance(resp.json, dict) else None
        return resp, total


# --------------------------------------------------------------------------
# Small helpers


class SettleDeadline:
    """One wait budget for a group of vreads (Hfs.vread_settled): it starts at
    the group's first 404 and lasts bound_s (default the sweeper's wait)."""

    def __init__(self, bound_s=None):
        self.bound = SWEEPER_WAIT_S if bound_s is None else bound_s
        self.until = None

    def left(self):
        if self.until is None:
            self.until = now() + self.bound
        return self.until - now()


def tenant(name):
    return f"ft-{name}-{RUN_ID}"


def histogram(values):
    h = {}
    for v in values:
        h[str(v)] = h.get(str(v), 0) + 1
    return dict(sorted(h.items()))


def phase_of(t, bounds):
    """bounds: [(name, start_t)], ascending; the last name whose start <= t."""
    name = bounds[0][0]
    for n, start in bounds:
        if t >= start:
            name = n
    return name


def statuses_by_phase(records, bounds, ops=None):
    out = {}
    for rec in records:
        if ops and rec.get("op") not in ops:
            continue
        p = phase_of(rec["t0"], bounds)
        out.setdefault(p, {})
        k = str(rec["status"])
        out[p][k] = out[p].get(k, 0) + 1
    return out


# The known gap (ADR-aacruzgon-0119, issue #194). A write whose intent INSERT
# (I1) times out answers 504 and never sends its CAS, but the intent may have
# landed on fewer than a quorum of replicas (node 1 only, in a partition). The
# running sweeper reads each time slice once, at LOCAL_QUORUM, and moves its
# mark past it whether or not rows came back, so such an intent, copied to the
# other replicas later by hints or repair, stays until its 24 h TTL or the next
# hfs restart's startup scan. Nothing a client reads depends on it.
#
# Only that case is excused. An intent whose I1 was acknowledged is on a
# quorum, and the sweeper must clear it whatever its CAS did; a leftover of
# that kind is a sweeper defect and fails the row. The REST answer does not say
# which step timed out (REST never sends a 504's message), so the step comes
# from hfs's own log, which names it: map_driver_error logs "Cassandra timed
# out operation=\"intent row\"" when I1 fails (write.rs, run_cas), and every
# CAS whose outcome is unknown logs "compare-and-swap outcome unknown" with the
# resource's id. A leftover intent is the known gap only when all of these hold:
#   (a) it has a write_id, and no stored version of its resource carries it
#       (its write never applied);
#   (b) its own request is known: exactly one of this row's writes of that
#       resource was in flight when the intent was stamped (enqueued_at, hfs's
#       clock; t0 and t1, the harness's; KNOWN_GAP_SKEW_S between them), and
#       it answered 504 (each resource has one writer, UpdateLoad, so its
#       writes never overlap);
#   (c) hfs logged an I1 timeout that ended that request: at most
#       KNOWN_GAP_ANSWER_S before its answer, after the stamp, and, when it is
#       hfs's own deadline ("request deadline of N ms"), N ms after the stamp
#       within KNOWN_GAP_SKEW_S (I1 is sent right after the stamp: no await
#       between them, write.rs);
#   (d) hfs logged no unknown CAS outcome for that resource during that request.
# A row with no readable hfs log excuses nothing (read_hfs_log).
KNOWN_GAP_SKEW_S = 0.25
KNOWN_GAP_ANSWER_S = 0.5
_HFS_LOG_TIME = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z\s")
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_I1_TIMEOUT = re.compile(r'Cassandra timed out operation="intent row" error=(.*)$')
_DEADLINE_MS = re.compile(r"request deadline of (\d+) ms")
_CAS_UNKNOWN = re.compile(r"compare-and-swap outcome unknown.* id=(\S+)")
# write.rs run_cas (ADR-aacruzgon-0098): a request held up since its intent was
# stamped writes a fresh intent before its CAS, and the earlier one stays.
_RESTAMP = re.compile(r"request held up since its intent was stamped.* id=(\S+)")
# The fresh intent is stamped just after that line; an earlier intent was
# stamped at least the hold before it (hfs's grace minus its request timeout,
# which config.rs keeps at or above the request timeout, 10 s by default).
RESTAMP_GAP_S = 0.05


def read_hfs_log():
    """(text, where) of hfs's log, or (None, why not): FT_HFS_LOG if set (a
    file; start-hfs.sh's host mode writes FT_OUT/hfs.log), else docker logs of
    the container start-hfs.sh starts (<project>-hfs), as the CI job runs it."""
    path = os.environ.get("FT_HFS_LOG")
    if path:
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                return f.read(), path
        except OSError as e:
            return None, f"FT_HFS_LOG {path}: {e}"
    rc, out = run(["docker", "logs", f"{PROJECT}-hfs"], timeout=120)
    if rc != 0:
        return None, f"docker logs {PROJECT}-hfs: exit {rc} {out.strip()[:200]}"
    return out, f"docker logs {PROJECT}-hfs"


def parse_hfs_log(text):
    """([(epoch s, deadline s or None)] of I1 timeouts, [(epoch s, id)] of unknown CAS outcomes)."""
    i1, cas = [], []
    for line in (text or "").splitlines():
        line = _ANSI.sub("", line)
        m = _HFS_LOG_TIME.match(line)
        if not m:
            continue
        t = (datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)  # noqa: UP017 - Python 3.9
             .timestamp() + float("0." + (m.group(2) or "0")))
        e = _I1_TIMEOUT.search(line)
        if e:
            d = _DEADLINE_MS.search(e.group(1))
            i1.append((t, int(d.group(1)) / 1000 if d else None))
            continue
        c = _CAS_UNKNOWN.search(line)
        if c:
            cas.append((t, c.group(1).strip('"')))
    return i1, cas


def parse_hfs_restamps(text):
    """[(epoch s, id)] of hfs's "request held up since its intent was stamped"
    lines: each wrote a fresh intent for that id, after the earlier one."""
    found = []
    for line in (text or "").splitlines():
        line = _ANSI.sub("", line)
        m, e = _HFS_LOG_TIME.match(line), _RESTAMP.search(line)
        if m and e:
            t = (datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)  # noqa: UP017 - Python 3.9
                 .timestamp() + float("0." + (m.group(2) or "0")))
            found.append((t, e.group(1).strip('"')))
    return found


def classify_leftover_intents(report, cluster, ten, rows):
    """(known gap, other) of leftover intent rows; see the note above."""
    known, other, wids = [], [], {}
    text, where = read_hfs_log()
    i1, cas = parse_hfs_log(text)
    restamps = parse_hfs_restamps(text)
    for row in rows:
        key = (row.get("resource_type"), row.get("id"))
        if key not in wids:
            wids[key] = cluster.version_write_ids(ten, *key)
        applied = row.get("write_id") is not None and row["write_id"] in wids[key].values()
        enq = (row.get("enqueued_ms") or 0) / 1000
        owners = [w for w in report.writes if w["tenant"] == ten and w["id"] == row.get("id")
                  and w["t0"] - KNOWN_GAP_SKEW_S <= enq <= w["t1"] + KNOWN_GAP_SKEW_S]
        owner = owners[0] if len(owners) == 1 else None
        i1_end, i1_lines, cas_seen, later = None, set(), [], []
        if owner:
            for k, (t, deadline) in enumerate(i1):
                near_answer = enq - KNOWN_GAP_SKEW_S <= t and \
                    owner["t1"] - KNOWN_GAP_ANSWER_S <= t <= owner["t1"] + KNOWN_GAP_SKEW_S
                on_deadline = deadline is None or abs(t - enq - deadline) <= KNOWN_GAP_SKEW_S
                if near_answer and on_deadline:
                    i1_end = t
                    i1_lines.add(k)
            cas_seen = [t for t, rid in cas if rid == row.get("id")
                        and owner["t0"] - KNOWN_GAP_SKEW_S <= t <= owner["t1"] + KNOWN_GAP_SKEW_S]
            # A fresh intent written after this one, in the same request: this
            # intent's I1 was acknowledged, and the I1 that timed out (if any)
            # was the fresh one's. The line names the id, so this is exact.
            later = [t for t, rid in restamps if rid == row.get("id")
                     and enq + RESTAMP_GAP_S < t <= owner["t1"] + KNOWN_GAP_SKEW_S]
        why = ("hfs's log not read: " + where if text is None
               else "its write applied" if applied
               else "no write_id" if not row.get("write_id")
               else f"{len(owners)} of this row's writes in flight at its stamp, not one" if owner is None
               else f"its request answered {owner['status']}, not 504" if owner["status"] != 504
               else "an unknown CAS outcome for it in hfs's log during its request" if cas_seen
               else ("hfs wrote a fresh intent for it after this one, in the same request (a held request, "
                     "ADR-aacruzgon-0098): this intent's I1 was acknowledged") if later
               else "no I1 timeout in hfs's log that ended its request" if i1_end is None
               else None)
        entry = {"id": row.get("id"), "version_id": row.get("version_id"), "write_id": row.get("write_id"),
                 "enqueued_ms": row.get("enqueued_ms"), "write_applied": applied,
                 "request": ([report.rel(owner["t0"]), report.rel(owner["t1"]), owner["status"]] if owner
                             else [[report.rel(w["t0"]), report.rel(w["t1"]), w["status"]] for w in owners]),
                 "i1_timeout_logged": report.rel(i1_end) if i1_end is not None else None}
        if why:
            entry["not_the_known_gap"] = why
            other.append(entry)
        else:
            known.append((entry, i1_lines))
    # hfs's I1 timeout line names no resource, and a round's writes start
    # together, so one line may fit several leftovers by time. Leftovers that
    # share a line form a group, and the group is excused only when each of
    # them can be given a line of its own (a matching that covers the group:
    # at least as many distinct lines as leftovers, in every part of it);
    # otherwise the whole group fails. Two same-round O1s with a line each
    # pass; two leftovers with one line between them fail (re-audit 5 F5-1,
    # re-audit 6 F6-2).
    excused = []
    for group in _line_groups(known):
        if _lines_cover(group):
            excused += [e for e, _ in group]
            continue
        for entry, _lines in group:
            others = [e["id"] for e, _ in group if e is not entry]
            entry["not_the_known_gap"] = (f"it and {others} fit {len(set().union(*(ls for _, ls in group)))} I1 timeout "
                                          "line(s) in hfs's log, too few to give each its own")
            other.append(entry)
    return excused, other


def _line_groups(known):
    """[(entry, lines)] split into groups that share I1 timeout lines."""
    groups = []
    for item in known:
        joined = [g for g in groups if any(item[1] & ls for _, ls in g)]
        merged = [x for x in known if x is item or any(x is y for g in joined for y in g)]  # input order
        groups = [g for g in groups if g not in joined] + [merged]
    return groups


def _lines_cover(group):
    """Whether every leftover of the group can be given a distinct line it
    fits (a bipartite matching of the whole group; Hall's condition)."""
    owner = {}

    def take(k, seen):
        for line in group[k][1]:
            if line not in seen:
                seen.add(line)
                if line not in owner or take(owner[line], seen):
                    owner[line] = k
                    return True
        return False

    return all(take(k, set()) for k in range(len(group)))


def check_no_intents(report, cluster, ten, known_gap=False):
    """After the sweeper's wait, no intent row is left for the tenant. With
    known_gap, an intent of the known gap above is recorded, not failed (one
    INFO line naming ADR-aacruzgon-0119 and #194); any other leftover fails,
    with the reason it is not the known gap."""
    took, rows = cluster.wait_no_intents(ten, SWEEPER_WAIT_S + 60)
    known, other = [], rows
    if took is None and known_gap and rows:
        known, other = classify_leftover_intents(report, cluster, ten, rows)
    if took is not None:
        detail = f"after {took} s"
    elif known_gap and rows and not other:
        detail = f"none but the known gap's {len(known)} (the next line)"
    else:
        detail = f"left: {other}"
    report.check("no intent row left for the tenant (sweeper finished)", took is not None or (rows and not other),
                 detail)
    if known_gap:
        report.check("known gap (ADR-aacruzgon-0119, #194): no intent left by a write whose intent INSERT timed "
                     "out (504, hfs's log) and never applied", not known,
                     f"{len(known)} left until the TTL or an hfs restart: {known}" if known else "none",
                     level="info")
    return known, other


def check_index_final(report, hfs, cluster, ten, live, gone=(), old_values=None, known_gap=False):
    """After the sweeper's wait: no intent left, each live id found by its
    current identifier and nothing else, old values and deleted ids found by
    nobody, and count equal to the live count.

    live: {id: current identifier value}; gone: identifier values of deleted
    resources; old_values: {id: [values no longer current]} (sampled);
    known_gap: see check_no_intents."""
    check_no_intents(report, cluster, ten, known_gap=known_gap)
    wrong = []
    for rid, value in live.items():
        resp, hits = hfs.search_ident(ten, value, phase="final")
        if resp.status != 200 or [h[0] for h in hits] != [rid] or any(h[1] != value for h in hits):
            wrong.append({"id": rid, "value": value, "status": resp.status, "hits": hits})
    report.check("search by each live resource's current identifier returns exactly it", not wrong,
                 f"{len(live)} searched" + (f"; wrong: {wrong[:5]}" if wrong else ""))
    stale = []
    for rid, values in (old_values or {}).items():
        for value in values:
            resp, hits = hfs.search_ident(ten, value, phase="final")
            if resp.status != 200 or hits:
                stale.append({"id": rid, "value": value, "status": resp.status, "hits": hits})
    for value in gone:
        resp, hits = hfs.search_ident(ten, value, phase="final")
        if resp.status != 200 or hits:
            stale.append({"value": value, "deleted": True, "status": resp.status, "hits": hits})
    n_old = sum(len(v) for v in (old_values or {}).values()) + len(gone)
    report.check("search by an old or deleted identifier returns nothing", not stale,
                 f"{n_old} searched" + (f"; found: {stale[:5]}" if stale else ""))
    counts = [hfs.count(ten, phase="final")[1] for _ in range(5)]
    report.check("count equals the live resources, five reads", all(c == len(live) for c in counts),
                 f"live {len(live)}, counts {counts}")


class UpdateLoad:
    """Update load through hfs, and the tag-check probe, for rows 3 and 12.

    Each writer owns some Patients and updates them in turn, every write with
    a new identifier value <id>-g<n>; with if_match, each sends the version it
    last saw (an LWT with a condition), and after an answer that leaves the
    version unknown (504, 503, no answer) it reads the resource again. Each
    searcher searches a random Patient by a random value it has been given,
    old or current, and records a stale hit: a returned resource whose own
    identifier is not the value searched for. The tag check must hide every
    index row whose version is not the resource's current one (walkthrough
    5.1 step 4), so a stale hit is a wrong search result, whatever the fault.
    """

    def __init__(self, report, hfs, ten, ids, writers=4, searchers=1, if_match=False, pause_s=0.0):
        self.r, self.hfs, self.ten, self.if_match, self.pause_s = report, hfs, ten, if_match, pause_s
        self.ids = list(ids)
        self.gen = {rid: 1 for rid in self.ids}
        self.version = {rid: 1 for rid in self.ids}
        self.acked = {rid: [(1, 1)] for rid in self.ids}  # (gen, version) answered 2xx
        self.unknown = {rid: [] for rid in self.ids}  # gens answered 503/504/none
        self.stale, self.searches = [], 0
        self.stop_ev = threading.Event()
        self.threads, self.started = [], []
        self._lock = threading.Lock()
        owned = [self.ids[i::writers] for i in range(writers)]
        for k in range(writers):
            if owned[k]:
                self.threads.append(threading.Thread(target=self._writer, args=(owned[k],), daemon=True))
        for k in range(searchers):
            self.threads.append(threading.Thread(target=self._searcher, args=(k,), daemon=True))

    def start(self):
        """Starts every thread; one that cannot start raises, and stop() then
        joins only those that did (a thread never started cannot be joined)."""
        for t in self.threads:
            t.start()
            self.started.append(t)

    def stop(self):
        self.stop_ev.set()
        stop_threads(self.started)

    def _writer(self, mine):
        i = 0
        while not self.stop_ev.is_set():
            rid = mine[i % len(mine)]
            i += 1
            with self._lock:
                self.gen[rid] += 1
                g = self.gen[rid]
            resp = self.hfs.put(self.ten, rid, f"{rid}-g{g}",
                                if_match=self.version[rid] if self.if_match else None, gen=g)
            with self._lock:
                if resp.status in (200, 201) and resp.version:
                    self.version[rid] = resp.version
                    self.acked[rid].append((g, resp.version))
                elif resp.status in (0, 503, 504):
                    self.unknown[rid].append(g)
            if self.if_match and resp.status not in (200, 201):
                cur = self.hfs.get(self.ten, rid, resync=True)
                if cur.status == 200 and cur.version:
                    self.version[rid] = cur.version
            if self.pause_s:
                time.sleep(self.pause_s)

    def _searcher(self, k):
        rng = rnd(k)
        while not self.stop_ev.is_set():
            rid = rng.choice(self.ids)
            g = rng.randint(1, self.gen[rid])
            value = f"{rid}-g{g}"
            resp, hits = self.hfs.search_ident(self.ten, value, gen=g)
            with self._lock:
                self.searches += 1
                for hid, hval, hver in hits:
                    if hval != value:
                        self.stale.append({"t": self.r.rel(resp.t0), "searched": value, "hit": hid,
                                           "hit_value": hval, "hit_version": hver})

    def old_values(self, current, sample=4):
        """{id: some values written before the current one}: g1 and the last few."""
        out = {}
        for rid in self.ids:
            cur = current.get(rid)
            gens = [g for g in range(1, self.gen[rid] + 1) if f"{rid}-g{g}" != cur]
            pick = sorted(set(gens[:1] + gens[-sample:]))
            out[rid] = [f"{rid}-g{g}" for g in pick]
        return out


def stop_threads(threads, timeout=120):
    """Joins load threads already told to stop; raises if one is still running,
    since a request it records later would be missing from what the row reads."""
    for t in threads:
        t.join(timeout=timeout)
    alive = [t.name for t in threads if t.is_alive()]
    if alive:
        raise RuntimeError(f"{len(alive)} load threads still running {timeout} s after the stop: {alive[:4]}")


def main_guard(report, body):
    """Runs body(); a NotReady or crash ends the row as not run, with its files."""
    try:
        body()
    except NotReady as e:
        return report.finish(aborted=str(e))
    except Exception as e:  # noqa: BLE001 - the row's files must still be written
        import traceback
        report.log(traceback.format_exc())
        return report.finish(aborted=f"{type(e).__name__}: {e}")
    return report.finish()


def preflight(report, cluster, hfs):
    if cluster.wait_all_un(views=(1,), timeout=60) is None:
        raise NotReady(f"node 1 does not see {NODE_COUNT} nodes UN ({cluster.status(1)})")
    if not hfs.wait_ready(60):
        raise NotReady(f"hfs at {HFS_URL} does not answer GET /metadata")
    meta = hfs.request("GET", "/metadata").json or {}
    patient = [x for rest in meta.get("rest", []) for x in rest.get("resource", []) if x.get("type") == "Patient"]
    names = {p.get("name") for x in patient for p in x.get("searchParam", [])}
    if "identifier" not in names:
        raise NotReady("hfs does not list Patient identifier in /metadata: its spec SearchParameters did not load "
                       "(HFS_DATA_DIR, start-hfs.sh), and it would ignore identifier= instead of searching")


def rnd(seed=None):
    return random.Random(seed if seed is not None else time.time_ns())


if __name__ == "__main__":
    sys.exit("ftlib.py is a module; run a row script or run-all.sh")
