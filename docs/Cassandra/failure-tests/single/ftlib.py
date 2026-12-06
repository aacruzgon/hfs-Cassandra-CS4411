"""Shared helpers for the single-node failure tests (roadmap section 6, row 8.1).

Standard library only, Python 3.9 or later, like docs/Cassandra/demo/demo.py.
Every script reads its setup from the environment (README.md, "Setup"):

    FT_CONTAINER   the Cassandra container (docker exec, docker kill, docker start)
    FT_CQL         host:port of that node's native port, as HFS reaches it
    FT_HFS_BIN     the hfs binary, built with the cassandra feature
    FT_HFS_PORT    the port each script starts hfs on (default 39080)
    FT_OUT         a directory for hfs logs and JSON results (default ./ft-out)
    FT_CHECK_CMD   the post-suite sweep and consistency check, run by the shell;
                   default: README.md, "The consistency check"
    FT_RUN_ID      a suffix for the tenants of this run (default: the time)

A script prints `check: <name> ... PASS|FAIL`, `record: <name> ... held|BROKEN`,
`measure: <key>=<value>` and `verdict: PASS|FAIL` lines; run.py compares the check
and verdict lines with expected/<row>.txt. A record line is a property the script
observes and reports without failing on it (row 14 under `periodic`).
"""

import atexit
import json
import os
import random
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

# The repository root, which hfs and the consistency check run from.
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".."))

DEFAULT_CHECK_CMD = (
    "cargo test -p helios-persistence --features cassandra --lib -- "
    "--ignored --exact backends::cassandra::sweeper::post_suite::post_suite_sweep_and_check "
    "--nocapture"
)

# commitlog_sync: periodic, commitlog_sync_period 10000ms (docker/cassandra/docker-compose.yml,
# "Unchanged"; cassandra_latest.yaml as shipped).
COMMITLOG_SYNC_PERIOD_S = 10.0
NODE_SETTINGS = ("commitlog_sync", "commitlog_sync_period", "commitlog_sync_group_window",
                 "commitlog_disk_access_mode", "paxos_variant")


def env(name, default=None):
    value = os.environ.get(name, "").strip()
    if value:
        return value
    if default is None:
        sys.exit(f"{name} is not set (docs/Cassandra/failure-tests/README.md, Setup)")
    return default


class Config:
    def __init__(self, check_node=True):
        self.container = env("FT_CONTAINER")
        self.cql = env("FT_CQL")
        self.hfs_bin = env("FT_HFS_BIN")
        self.hfs_port = int(env("FT_HFS_PORT", "39080"))
        self.out = os.path.abspath(env("FT_OUT", "ft-out"))
        self.check_cmd = env("FT_CHECK_CMD", DEFAULT_CHECK_CMD)
        self.run_id = env("FT_RUN_ID", time.strftime("%Y%m%d%H%M%S"))
        os.makedirs(self.out, exist_ok=True)
        if self.cql.endswith(":59042"):
            sys.exit("FT_CQL names the shared dev node (59042): use a node of your own")
        if check_node:
            self.check_node()

    def check_node(self):
        """Exits unless FT_CQL reaches FT_CONTAINER's native port: a host port Docker publishes for the
        container's 9042, or the container's own address with 9042. A port published on any address
        (0.0.0.0, ::) is the container's only on this machine, so FT_CQL's host must then be this machine.
        Otherwise a script would drain, kill or reconfigure one node while hfs and the consistency check use
        another, and a row could pass without its node ever changing. run.py calls it after --fresh-node has
        started the container."""
        host, _, port = self.cql.rpartition(":")
        host = host.strip("[]")
        p = subprocess.run(["docker", "inspect", "-f", "{{json .NetworkSettings}}", self.container],
                           capture_output=True, text=True, timeout=60)
        if p.returncode != 0:
            sys.exit(f"FT_CONTAINER {self.container}: docker inspect failed: {p.stderr.strip()}")
        net = json.loads(p.stdout)
        published = [(b.get("HostIp") or "", b.get("HostPort")) for b in (net.get("Ports") or {}).get("9042/tcp") or []]
        addresses = {n.get("IPAddress") for n in (net.get("Networks") or {}).values()} - {"", None}
        anywhere = {"", "0.0.0.0", "::"}
        local = {"127.0.0.1", "localhost", "::1"}
        ok = (port == "9042" and host in addresses) or any(
            port == host_port and (host == host_ip or (host in local and host_ip in local)
                                   or (host_ip in anywhere and this_machine(host)))
            for host_ip, host_port in published)
        if not ok:
            sys.exit(f"FT_CQL {self.cql} does not reach FT_CONTAINER {self.container}, which publishes 9042 on "
                     f"{[f'{h}:{p}' for h, p in published] or 'no host port'} at {sorted(addresses)}: "
                     "both must name the same node")

    def tenant(self, row):
        # test- prefix: the post-suite check sweeps and checks every test- tenant (RV22).
        return f"test-ft-{row}-{self.run_id}"


def this_machine(host):
    """Whether `host` names this machine: it resolves, and a socket here can bind every address it resolves
    to (127.0.0.1, localhost, 0.0.0.0, this machine's own LAN address; never another machine's)."""
    try:
        found = {info[4][0] for info in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)}
    except OSError:
        return False
    for address in found:
        try:
            with socket.socket(socket.AF_INET6 if ":" in address else socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind((address, 0))
        except OSError:
            return False
    return bool(found)


# ---------------------------------------------------------------- results


class Result:
    """The check, measure and verdict lines of one script, and its JSON record."""

    def __init__(self, cfg, row, title):
        self.cfg, self.row, self.title = cfg, row, title
        self.checks, self.records, self.measures, self.notes = [], [], {}, []
        self.started = time.time()
        print(f"== {row}: {title}", flush=True)

    def check(self, name, ok, detail=""):
        ok = bool(ok)
        self.checks.append({"name": name, "pass": ok, "detail": detail})
        print(f"check: {name} ... {'PASS' if ok else 'FAIL'}", flush=True)
        if detail and not ok:
            print(f"  detail: {detail}", flush=True)
        return ok

    def record(self, name, held, detail=""):
        """A property observed and reported, never failing the script: not compared with expected/."""
        held = bool(held)
        self.records.append({"name": name, "held": held, "detail": detail})
        print(f"record: {name} ... {'held' if held else 'BROKEN'}", flush=True)
        if detail and not held:
            print(f"  detail: {detail}", flush=True)
        return held

    def measure(self, key, value):
        self.measures[key] = value
        print(f"measure: {key}={value}", flush=True)

    def note(self, text):
        self.notes.append(text)
        print(f"note: {text}", flush=True)

    def finish(self):
        ok = bool(self.checks) and all(c["pass"] for c in self.checks)
        seconds = round(time.time() - self.started, 1)
        self.measure("seconds", seconds)
        print(f"verdict: {'PASS' if ok else 'FAIL'}", flush=True)
        path = os.path.join(self.cfg.out, f"{self.row}-{self.cfg.run_id}.json")
        with open(path, "w") as f:
            json.dump(
                {
                    "row": self.row,
                    "title": self.title,
                    "run_id": self.cfg.run_id,
                    "pass": ok,
                    "seconds": seconds,
                    "checks": self.checks,
                    "records": self.records,
                    "measures": self.measures,
                    "notes": self.notes,
                },
                f,
                indent=1,
            )
        return 0 if ok else 1


# ---------------------------------------------------------------- HTTP


class Response:
    def __init__(self, status, headers, body):
        self.status, self.headers, self.body = status, headers, body

    def json(self):
        try:
            return json.loads(self.body) if self.body else None
        except ValueError:
            return None

    def etag_version(self):
        tag = self.headers.get("ETag") or self.headers.get("etag") or ""
        tag = tag.replace("W/", "").strip('"')
        return int(tag) if tag.isdigit() else None


def request(base, method, path, tenant, body=None, headers=None, timeout=30.0):
    """One request; a connection error or a timeout is status 0 with the error as body."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Accept", "application/fhir+json")
    req.add_header("X-Tenant-ID", tenant)
    if data is not None:
        req.add_header("Content-Type", "application/fhir+json")
    for key, value in (headers or {}).items():
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return Response(resp.status, dict(resp.headers), resp.read().decode())
    except urllib.error.HTTPError as e:
        # An error status whose body is cut off is a dropped connection too: status 0, not the status.
        try:
            return Response(e.code, dict(e.headers or {}), e.read().decode(errors="replace"))
        except Exception as cut:  # noqa: BLE001
            return Response(0, {}, f"{e.code} with its body cut off: {type(cut).__name__}: {cut}")
        finally:
            if e.fp is not None:
                e.close()
    except Exception as e:  # noqa: BLE001 (a dropped connection is a result here)
        return Response(0, {}, f"{type(e).__name__}: {e}")


def first_issue(r):
    """The first issue of an OperationOutcome answer, as a dict; None when the body is not an
    OperationOutcome whose `issue` is a list starting with an object (JSON allows `"issue": [null]`). A
    malformed body then fails the caller's check instead of raising out of the script."""
    body = r.json()
    if not isinstance(body, dict) or body.get("resourceType") != "OperationOutcome":
        return None
    issues = body.get("issue")
    if not isinstance(issues, list) or not issues or not isinstance(issues[0], dict):
        return None
    return issues[0]


def patient(pid, version_tag, birth="1980-01-01", gender="unknown"):
    """A Patient whose identifier names this version, so a token search can tell versions apart."""
    return {
        "resourceType": "Patient",
        "id": pid,
        "identifier": [{"system": "urn:ft", "value": f"{pid}-{version_tag}"}],
        "birthDate": birth,
        "gender": gender,
    }


def search_ids(base, tenant, query, page=100, limit=100000, responses=None):
    """Every id a search returns, following `next` links; (ids, statuses, error). A non-200 page, a page
    that is not a Bundle, an OperationOutcome entry in any page, or a `next` link left past `limit` ids
    is the error. Each page's Response is appended to `responses` when one is given."""
    ids, statuses, outcomes = [], [], []
    path = f"/Patient?{query}&_count={page}" if query else f"/Patient?_count={page}"
    while path:
        if len(ids) > limit:
            return ids, statuses, f"stopped at {len(ids)} ids (limit {limit}) with a next link left"
        r = request(base, "GET", path, tenant, timeout=120.0)
        statuses.append(r.status)
        if responses is not None:
            responses.append(r)
        if r.status != 200:
            return ids, statuses, r.body[:500]
        bundle = r.json()
        if not isinstance(bundle, dict) or bundle.get("resourceType") != "Bundle":
            return ids, statuses, f"not a Bundle: {r.body[:300]}"
        for e in bundle.get("entry", []):
            # An OperationOutcome entry (search.mode "outcome") carries the server's warnings, such as
            # "search parameter(s) not supported by this server and ignored": not a match, but the
            # search did not run as asked, so it is returned as the error.
            if (e.get("search") or {}).get("mode") == "outcome":
                outcomes += [i.get("diagnostics") or (i.get("details") or {}).get("text") or i.get("code")
                             for i in (e.get("resource") or {}).get("issue", [])] or ["(no issue)"]
            elif "resource" in e:
                ids.append(e["resource"]["id"])
        path = None
        for link in bundle.get("link", []):
            if link.get("relation") == "next":
                url = link["url"]
                path = url[len(base):] if url.startswith(base) else None
                if path is None:
                    return ids, statuses, f"next link outside {base}: {url}"
    return ids, statuses, (f"OperationOutcome in the Bundle: {sorted(set(map(str, outcomes)))}" if outcomes else None)


def count(base, tenant, query=""):
    """`Bundle.total` of `GET /Patient?_summary=count`; (total or None, status)."""
    path = "/Patient?_summary=count" + (f"&{query}" if query else "")
    r = request(base, "GET", path, tenant, timeout=120.0)
    total = (r.json() or {}).get("total") if r.status == 200 else None
    return total, r.status


# ---------------------------------------------------------------- hfs

# Every hfs a script started and has not stopped, stopped when the script exits, however it exits (a check
# that raises, SystemExit): a child left running would hold FT_HFS_PORT, and the next row could not start.
_RUNNING = set()
atexit.register(lambda: [h.stop() for h in list(_RUNNING)])


class Hfs:
    """An hfs process of this script's own, on FT_HFS_PORT."""

    def __init__(self, cfg, name, sweeper=False, extra=None):
        self.cfg, self.name = cfg, name
        self.base = f"http://127.0.0.1:{cfg.hfs_port}"
        self.log_path = os.path.join(cfg.out, f"hfs-{name}-{cfg.run_id}.log")
        self.sweeper, self.extra = sweeper, extra or {}
        self.proc = None
        self.starts = 0

    def start(self, wait=180.0):
        probe = request(self.base, "GET", "/metadata", "x", timeout=2.0)
        if probe.status != 0 or "Connection refused" not in probe.body:
            raise SystemExit(f"port {self.cfg.hfs_port} is not free ({probe.status} {probe.body[:80]})")
        child_env = {
            k: v
            for k, v in os.environ.items()
            if not (k.startswith("HFS_") or k.startswith("OTEL_") or k == "RUST_LOG")
        }
        child_env.update(
            {
                "HFS_STORAGE_BACKEND": "cassandra",
                "HFS_CASSANDRA_CONTACT_POINTS": self.cfg.cql,
                "HFS_CASSANDRA_SWEEPER_ENABLED": "true" if self.sweeper else "false",
                "HFS_DEFAULT_TENANT": self.cfg.tenant("default"),
                "HFS_SEED_CONFORMANCE": "false",
                "HFS_SERVER_HOST": "127.0.0.1",
                "HFS_SERVER_PORT": str(self.cfg.hfs_port),
                "HFS_BASE_URL": self.base,
                "HFS_LOG_LEVEL": "info",
            }
        )
        child_env.update(self.extra)
        log = open(self.log_path, "a")
        log.write(f"\n===== start {self.starts} at {time.strftime('%H:%M:%S')}\n")
        log.flush()
        # From the repository root, wherever the script was started: hfs reads its SearchParameter
        # registry from ./data, and elsewhere falls back to a minimal one that ignores most parameters.
        self.proc = subprocess.Popen(
            [self.cfg.hfs_bin], env=child_env, stdout=log, stderr=subprocess.STDOUT, cwd=REPO
        )
        _RUNNING.add(self)
        self.starts += 1
        deadline = time.time() + wait
        while time.time() < deadline:
            if self.proc.poll() is not None:
                _RUNNING.discard(self)
                raise SystemExit(f"hfs exited with {self.proc.returncode}; see {self.log_path}")
            if request(self.base, "GET", "/metadata", "x", timeout=5.0).status == 200:
                return
            time.sleep(0.5)
        self.stop()
        raise SystemExit(f"hfs did not answer /metadata within {wait} s; see {self.log_path}")

    def kill9(self):
        os.kill(self.proc.pid, signal.SIGKILL)
        self.proc.wait()
        _RUNNING.discard(self)

    def stop(self):
        _RUNNING.discard(self)
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


# ---------------------------------------------------------------- the node


def docker(*args, timeout=300, check=True):
    p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise SystemExit(f"docker {' '.join(args)} failed: {p.stderr.strip()}")
    return p.stdout


def nodetool(cfg, *args, timeout=600):
    # A small heap for the nodetool JVM, as the required job does.
    return docker("exec", "-e", "MAX_HEAP_SIZE=128m", cfg.container, "nodetool", *args, timeout=timeout)


def cqlsh(cfg, statement, timeout=120):
    return docker("exec", cfg.container, "cqlsh", "-e", statement, timeout=timeout)


def wait_cql(cfg, wait=300.0):
    """Waits until cqlsh in the container answers; returns the seconds it took. Each probe has its own
    timeout, within what is left of `wait`, so a `docker exec` that stalls cannot hold the row past it."""
    started = time.monotonic()
    deadline = started + wait
    while (left := deadline - time.monotonic()) > 0:
        try:
            p = subprocess.run(
                ["docker", "exec", cfg.container, "cqlsh", "-e", "SELECT release_version FROM system.local"],
                capture_output=True,
                text=True,
                timeout=min(30.0, left),
            )
            if p.returncode == 0:
                return round(time.monotonic() - started, 1)
        except subprocess.TimeoutExpired:
            pass
        time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
    raise SystemExit(f"{cfg.container} did not answer CQL within {wait} s")


def node_settings(cfg, names=NODE_SETTINGS):
    """The node's running values of `names`, from system_views.settings."""
    quoted = ", ".join(f"'{n}'" for n in names)
    out = cqlsh(cfg, f"SELECT name, value FROM system_views.settings WHERE name IN ({quoted})")
    rows = [l.split("|") for l in out.splitlines() if l.count("|") == 1]
    return {k.strip(): v.strip() for k, v in rows if k.strip() != "name"}


def set_commitlog_sync(cfg, mode):
    """Test node only: runs the node with `commitlog_sync: mode` (periodic, the shipped default, or batch).

    Edits the container's own /etc/cassandra/cassandra_latest.yaml, which docker/cassandra/entrypoint.sh
    copies over cassandra.yaml on every boot, from a copy of the shipped file kept beside it; then
    `nodetool drain`, `docker stop` and `docker start`. The change lasts until the container is recreated
    (`--fresh-node`, `down`). batch takes no commitlog_sync_period (DatabaseDescriptor rejects one), so its
    line is commented out. Returns the restart's seconds, or 0 when the node already ran `mode`.
    """
    if mode not in ("periodic", "batch"):
        raise SystemExit(f"commitlog_sync {mode!r}: the failure tests run periodic or batch")
    if node_settings(cfg).get("commitlog_sync") == mode:
        return 0.0
    started = time.time()
    y = "/etc/cassandra/cassandra_latest.yaml"
    script = (
        f"set -eu; y={y}; [ -f $y.ft-shipped ] || cp $y $y.ft-shipped; cp $y.ft-shipped $y; "
        "grep -qx 'commitlog_sync: periodic' $y; grep -qx 'commitlog_sync_period: 10000ms' $y; "
        f"sed -i -E 's|^commitlog_sync: .*|commitlog_sync: {mode}|' $y"
    )
    if mode != "periodic":
        script += f"; sed -i -E 's|^commitlog_sync_period: .*|# commitlog_sync_period: none for {mode} (failure tests)|' $y"
    docker("exec", "-u", "root", cfg.container, "sh", "-c", script)
    nodetool(cfg, "drain")
    docker("stop", cfg.container)
    docker("start", cfg.container)
    wait_cql(cfg)
    got = node_settings(cfg).get("commitlog_sync")
    if got != mode:
        raise SystemExit(f"{cfg.container} runs commitlog_sync {got} after the restart, not {mode}")
    return round(time.time() - started, 1)


def node_logs(cfg, since_epoch):
    p = subprocess.run(
        ["docker", "logs", "--since", str(int(since_epoch)), cfg.container],
        capture_output=True,
        text=True,
    )
    return p.stdout + p.stderr


def replayed_mutations(log_text):
    """The last `Log replay complete, N replayed mutations` in a node log, or None."""
    found = None
    for line in log_text.splitlines():
        if "Log replay complete" in line:
            part = line.split("Log replay complete,")[1].split("replayed mutations")[0]
            try:
                found = int(part.strip())
            except ValueError:
                pass
    return found


def tablestats(cfg, table):
    """The tombstone and read figures of `nodetool tablestats helios.<table>`."""
    out = nodetool(cfg, "tablestats", f"helios.{table}")
    keys = {
        "Average tombstones per slice (last five minutes)": "avg_tombstones_per_slice",
        "Maximum tombstones per slice (last five minutes)": "max_tombstones_per_slice",
        "Average live cells per slice (last five minutes)": "avg_live_cells_per_slice",
        "Maximum live cells per slice (last five minutes)": "max_live_cells_per_slice",
        "Local read count": "local_read_count",
        "Local write count": "local_write_count",
        "Compacted partition maximum bytes": "max_partition_bytes",
        "SSTable count": "sstables",
    }
    stats = {}
    for line in out.splitlines():
        if ":" not in line:
            continue
        key, value = line.strip().split(":", 1)
        if key in keys:
            stats[keys[key]] = value.strip()
    return stats


# ---------------------------------------------------------------- the consistency check


def consistency_check(cfg, res, label, as_check=True):
    """RV22's post-suite check: one grace-0 sweep of every test- tenant, then the index consistency
    check over them. Run only when no writer is left (hfs stopped or idle)."""
    log_path = os.path.join(cfg.out, f"post-suite-{label}-{cfg.run_id}.log")
    child_env = dict(os.environ)
    child_env["HFS_TEST_POST_SUITE_URL"] = cfg.cql
    child_env["HFS_TEST_POST_SUITE_STRICT"] = "1"
    started = time.time()
    with open(log_path, "w") as log:
        p = subprocess.run(cfg.check_cmd, shell=True, env=child_env, stdout=log, stderr=subprocess.STDOUT,
                           cwd=REPO)
    text = open(log_path).read()
    import re

    clean = re.sub(r"\x1b\[[0-9;]*m", "", text)
    verdict = [l for l in clean.splitlines() if "[post-suite-verdict" in l]
    sweep = [l.strip() for l in clean.splitlines() if "[sweep-pass" in l or "[post-suite " in l]
    ran_once = "test result: ok. 1 passed;" in clean
    res.measure(f"{label}_check_seconds", round(time.time() - started, 1))
    for line in sweep[:3]:
        res.note(f"{label}: {line[:400]}")
    ok = bool(p.returncode == 0 and ran_once and verdict and "pass=true" in verdict[-1])
    detail = f"exit {p.returncode}; {verdict[-1] if verdict else 'no verdict line'}; log {log_path}"
    if not as_check:
        res.measure(f"{label}_consistency_check_pass", ok)
        if not ok:
            res.note(f"{label}: {detail[:600]}")
        return ok
    return res.check(f"{label}: grace-0 sweep and consistency check pass", ok, detail)


# ---------------------------------------------------------------- load


class Op:
    __slots__ = ("writer", "seq", "kind", "id", "version", "sent", "acked", "status")

    def __init__(self, writer, seq, kind, pid, version):
        self.writer, self.seq, self.kind, self.id, self.version = writer, seq, kind, pid, version
        self.sent = self.acked = None
        self.status = None

    def as_dict(self):
        return {s: getattr(self, s) for s in self.__slots__}


def run_writers(n, body, stop):
    """Starts n threads running body(k, stop); returns them."""
    threads = [threading.Thread(target=body, args=(k, stop), daemon=True) for k in range(n)]
    for t in threads:
        t.start()
    return threads


def rng(cfg, row):
    seed = int(os.environ.get("FT_SEED", "0") or 0) or random.SystemRandom().randrange(1, 2**31)
    return random.Random(seed), seed


def quote_cmd(cmd):
    return " ".join(shlex.quote(c) for c in cmd)
