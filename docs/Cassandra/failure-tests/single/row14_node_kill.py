#!/usr/bin/env python3
"""Row 14, "Node kill, RF 1", on the single node (roadmap section 6), in two variants.

Section 6: "Cassandra killed with `kill -9` under write load on the single node, then restarted" ->
"Up to one `commitlog_sync_period` (10 s) of acknowledged writes lost, LWTs included, as a clean
prefix (`spike-findings.md`, B4 and C); no half-applied batch; no index row for a resource whose CAS
was lost, since the intent row is written before the CAS (inferred from the shared commit log, to be
measured here)".

Measured on #193: under `commitlog_sync: periodic` that inference does not hold. A table flushed after
the commit log's last sync keeps writes the commit log loses for every other table, so after the kill
the tables disagree, and no intent is left for the sweeper to repair it (the resource reads at a
version that `vread`, search and `count` do not have). Under `batch` the commit log is synced before a
write reaches any memtable, and the gap closed in every run. Alan's decision on #193, option (b): the
single node under `periodic` is not durable across tables after a `kill -9`; RF 3 is the production
answer. So:

- `row14` (the default) runs the node with `commitlog_sync: batch`, a test-node setting
  (ftlib.set_commitlog_sync), and checks: no acknowledged write lost, no cross-table disagreement.
- `row14periodic` (FT_ROW14_RECORD=1) runs the same scenario under `periodic`, the shipped default that
  the benchmark keeps (ADR-aacruzgon-0001, 0005), and records the same properties as `record:` lines
  without failing on them. Only its harness lines are checks.

FT_ROW14_SYNC overrides the mode (periodic or batch), for a mutant run. FT_WRITERS clients (default 8)
each create a Patient and update it twice, then the next one, through one hfs with its sweeper off,
logging when each write was sent and acknowledged. FT_FLUSH_LEAD seconds (default 2) before the kill,
`nodetool flush` of FT_FLUSH_BEFORE_KILL (default "helios resources"; "none" for no flush) makes one
table durable past the commit log's last sync, the case that broke `periodic`. A random
FT_KILL_MIN..FT_KILL_MAX seconds in (default 12..25), `docker kill -s KILL` the node, then `docker
start` it. The same hfs must reconnect. Then it compares what survived with what was acknowledged,
before and after the grace-0 sweep and consistency check.
"""

import calendar
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

SLACK_S = 1.0  # clock and scheduling slack on the 10 s bound
SAMPLE = 400  # searches per check at most


def main():
    cfg = ftlib.Config()
    record = os.environ.get("FT_ROW14_RECORD", "") == "1"
    row = "row14periodic" if record else "row14"
    sync = os.environ.get("FT_ROW14_SYNC", "").strip() or ("periodic" if record else "batch")
    res = ftlib.Result(cfg, row, "Node kill, RF 1 (kill -9 under write load), commitlog_sync " + sync
                       + (", recorded" if record else ""))
    tenant = cfg.tenant(row)

    def claim(name, ok, detail=""):
        """A check in the strict variant; a record line, which never fails, in the periodic one."""
        return res.record(name, ok, detail) if record else res.check(name, ok, detail)

    res.measure("node_restart_for_commitlog_sync_seconds", ftlib.set_commitlog_sync(cfg, sync))
    settings = ftlib.node_settings(cfg)
    res.measure("commitlog_sync", settings.get("commitlog_sync"))
    res.measure("commitlog_sync_period", settings.get("commitlog_sync_period"))
    res.check("the node runs the commit-log mode this variant asks for", settings.get("commitlog_sync") == sync,
              f"{settings} vs {sync}")
    writers = int(os.environ.get("FT_WRITERS", "8"))
    rand, seed = ftlib.rng(cfg, "row14")
    res.measure("seed", seed)
    kill_after = rand.uniform(float(os.environ.get("FT_KILL_MIN", "12")), float(os.environ.get("FT_KILL_MAX", "25")))
    res.measure("kill_after_seconds", round(kill_after, 2))
    hfs = ftlib.Hfs(cfg, row, sweeper=False)
    hfs.start()
    base = hfs.base
    ops_by_writer = [[] for _ in range(writers)]
    stop = threading.Event()
    clock = time.monotonic

    def writer(k, stop):
        i = 0
        while not stop.is_set():
            pid = f"w{k}-{i:05d}"
            for v in (1, 2, 3):
                if stop.is_set():
                    return  # between requests: no write is sent once the kill has come
                op = ftlib.Op(k, len(ops_by_writer[k]), "create" if v == 1 else "update", pid, v)
                body = ftlib.patient(pid, f"v{v}", birth=f"19{50 + v}-01-01", gender=["male", "female", "other"][v - 1])
                op.sent = clock()
                r = ftlib.request(base, "PUT", f"/Patient/{pid}", tenant, body, timeout=30)
                op.status = r.status
                ok = r.status in (200, 201) and r.etag_version() == v
                if ok:
                    op.acked = clock()
                ops_by_writer[k].append(op)
                if not ok:
                    return  # the first failure ends this writer, so its acknowledged writes are a sequence
            i += 1

    # FT_FLUSH_BEFORE_KILL: `nodetool flush` arguments ("helios resources" by default, "helios" for every
    # table) run FT_FLUSH_LEAD seconds before the kill, to make one table durable past the commit-log sync
    # on purpose; "none", only Cassandra's own flushes happen. The node log's flushes in the last
    # commitlog_sync_period before the kill are recorded either way.
    flush_args = os.environ.get("FT_FLUSH_BEFORE_KILL", "helios resources").split()
    if flush_args == ["none"]:
        flush_args = []
    flush_lead = float(os.environ.get("FT_FLUSH_LEAD", "2"))
    t_start = clock()
    wall_start = time.time()
    # When each writer stopped: one that stopped before the kill (its write failed) left the node idle, and
    # a kill of an idle node is not a kill under write load.
    ended = {}

    def tracked(k, stop):
        try:
            writer(k, stop)
        finally:
            ended[k] = clock()

    threads = ftlib.run_writers(writers, tracked, stop)
    if flush_args:
        time.sleep(max(0.0, kill_after - flush_lead))
        ftlib.nodetool(cfg, "flush", *flush_args)
        res.measure("flushed_before_kill", " ".join(flush_args))
        time.sleep(max(0.0, kill_after - (clock() - t_start)))
    else:
        time.sleep(kill_after)
    wall_kill = time.time()
    t_kill_sent = clock()
    ftlib.docker("kill", "-s", "KILL", cfg.container)
    t_kill = clock()
    stop.set()
    for t in threads:
        t.join(60)
    # A writer still waiting for an answer could send its next write to the restarted node, which would
    # count as written before the kill: no restart until every writer has stopped.
    alive = sum(t.is_alive() for t in threads)
    if not res.check("every writer stopped before the node restarted", not alive, f"{alive} still running"):
        ftlib.docker("start", cfg.container)
        hfs.stop()
        return res.finish()
    ftlib.docker("start", cfg.container)
    res.measure("cql_back_seconds", ftlib.wait_cql(cfg))
    replayed = ftlib.replayed_mutations(ftlib.node_logs(cfg, wall_kill))
    res.measure("commitlog_replayed_mutations", replayed)
    # Memtable flushes in the sync period before the kill, with how long before it each was enqueued: one
    # enqueued after the commit log's last sync (inside the loss window) keeps, in that table only, writes
    # the commit log's cut loses for every other table.
    flushes = []
    for l in ftlib.node_logs(cfg, wall_start).splitlines():
        if "Enqueuing flush of " not in l:
            continue
        try:
            stamp = l.split("] ")[1][:23]  # 2026-12-04T04:50:50,873, UTC
            at = calendar.timegm(time.strptime(stamp[:19], "%Y-%m-%dT%H:%M:%S")) + int(stamp[20:23]) / 1000
        except (IndexError, ValueError):
            continue
        before = wall_kill - at
        if 0 <= before <= ftlib.COMMITLOG_SYNC_PERIOD_S:
            flushes.append(f"{l.split('Enqueuing flush of ')[1].split(',')[0]} {before:.2f}s")
    res.measure("flushes_in_last_sync_period_before_kill", flushes)

    deadline, back = time.time() + 180, False
    while time.time() < deadline:
        if ftlib.request(base, "GET", "/metadata", tenant).status == 200 and \
                ftlib.request(base, "GET", "/Patient/none", tenant).status == 404:
            back = True
            break
        time.sleep(1)
    res.check("hfs serves requests again without a restart", back)

    ops = [op for w in ops_by_writer for op in w]
    acked = [op for op in ops if op.acked is not None]
    res.measure("acknowledged_writes", len(acked))
    res.measure("write_rate_per_s", round(len(acked) / max(t_kill - t_start, 0.001), 1))
    res.measure("failed_answers", sorted({op.status for op in ops if op.acked is None}))
    res.check("load: writes were acknowledged before the kill", len(acked) > 0)
    early = sorted(k for k, t in ended.items() if t < t_kill_sent)
    res.check("load: every writer was still writing when the kill came", not early,
              f"{len(early)} of {writers} stopped before it, last answers "
              f"{sorted({ops_by_writer[k][-1].status for k in early if ops_by_writer[k]}, key=str)}")

    # Current version of every id the load touched: the read after the restart. Version 0 stands for a 404,
    # a confirmed absence; any other failed read (a 503) establishes nothing, so it fails the claim below
    # instead of passing as version 0.
    current = {}
    for pid in sorted({op.id for op in ops}):
        r = ftlib.request(base, "GET", f"/Patient/{pid}", tenant)
        current[pid] = (r.status, r.etag_version() if r.status == 200 else 0, r.json() if r.status == 200 else None)
    unread = [(pid, s[0]) for pid, s in current.items() if s[0] not in (200, 404)]
    claim("before the sweep: every id the load touched reads 200 or 404 (no failed read)", not unread,
          f"{len(unread)} e.g. {unread[:5]}")
    survived = lambda op: current[op.id][1] >= op.version  # noqa: E731
    lost = [op for op in acked if not survived(op)]
    res.measure("lost_acknowledged_writes", len(lost))
    unacked_applied = [op for op in ops if op.acked is None and survived(op)]
    res.measure("unacknowledged_writes_applied", len(unacked_applied))
    if lost:
        window = t_kill - min(op.acked for op in lost)
        res.measure("lost_window_seconds", round(window, 2))
    else:
        window = 0.0
        res.note("no acknowledged write was lost")
    claim("no acknowledged write was lost", not lost, f"{len(lost)} lost, window {window:.2f} s")
    claim(f"lost acknowledged writes were all acknowledged in the last {ftlib.COMMITLOG_SYNC_PERIOD_S:.0f} s",
          window <= ftlib.COMMITLOG_SYNC_PERIOD_S + SLACK_S, f"{window:.2f} s")

    prefix_ok = True
    for w in ops_by_writer:
        seen_lost = False
        for op in w:
            if op.acked is None:
                break
            if not survived(op):
                seen_lost = True
            elif seen_lost:
                prefix_ok = False
    claim("per client, the surviving writes are a prefix of its acknowledged writes", prefix_ok)
    if lost:
        cut = min(op.acked for op in lost)
        late = [op for op in ops if survived(op) and op.sent > cut]
        claim("across clients, no write sent after a lost write's acknowledgement survived (clean cut)",
          not late, f"{len(late)} e.g. {late[0].as_dict() if late else ''}")
    else:
        claim("across clients, no write sent after a lost write's acknowledgement survived (clean cut)", True)

    # No half-applied write: the current row's body is its own version's. Before the sweep only the current
    # version's row may be missing: a CAS that survived while its version row, written after it (step 4), was
    # lost is section 6 row 2's state ("`vread` of N+1 is 404 if the kill came before step 4, and correct
    # after the sweep"). Every earlier version must read.
    def vread_gaps():
        gaps = []
        for pid, (status, cur, _) in current.items():
            if status != 200:
                continue
            for v in range(1, cur + 1):
                if ftlib.request(base, "GET", f"/Patient/{pid}/_history/{v}", tenant).status != 200:
                    gaps.append((pid, v, cur))
            if ftlib.request(base, "GET", f"/Patient/{pid}/_history/{cur + 1}", tenant).status != 404:
                gaps.append((pid, cur + 1, cur))
        return gaps

    body_ok = all(body["identifier"][0]["value"] == f"{pid}-v{cur}"
                  for pid, (status, cur, body) in current.items() if status == 200)
    claim("every read body is its own version's", body_ok)
    before = vread_gaps()
    res.measure("before_sweep_missing_version_rows", len(before))
    claim("before the sweep: no version row is missing but a current version's (row 2's state)",
          all(v == cur for _, v, cur in before), f"{before[:5]}")

    # No index row for a lost write, before any sweep.
    lost_values = [f"{op.id}-v{op.version}" for op in lost][:SAMPLE]
    found = []
    for value in lost_values:
        ids, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{value}")
        if ids or err:
            found.append((value, ids, err))
    claim("before the sweep: a lost write's identifier finds nothing", not found, f"{found[:3]}")
    res.measure("lost_writes_searched", len(lost_values))
    hfs.stop()

    consistent = ftlib.consistency_check(cfg, res, "after-sweep", as_check=not record)
    if record:
        res.record("after-sweep: grace-0 sweep and consistency check pass", consistent)

    hfs.start()
    # Re-read every id: the sweep's LOCAL_SERIAL read finishes a CAS whose Paxos accept survived the kill
    # while its commit did not, so an acknowledged write the plain read missed after the restart can be
    # current now. The checks below are on this state.
    before_versions = {pid: v[1] for pid, v in current.items()}
    for pid in list(current):
        r = ftlib.request(base, "GET", f"/Patient/{pid}", tenant)
        current[pid] = (r.status, r.etag_version() if r.status == 200 else 0, r.json() if r.status == 200 else None)
    unread = [(pid, s[0]) for pid, s in current.items() if s[0] not in (200, 404)]
    claim("after the sweep: every id the load touched reads 200 or 404 (no failed read)", not unread,
          f"{len(unread)} e.g. {unread[:5]}")
    completed = [pid for pid in current if current[pid][1] != before_versions[pid]]
    res.measure("writes_completed_by_the_sweep", len(completed))
    lost_after = [op for op in acked if current[op.id][1] < op.version]
    res.measure("lost_acknowledged_writes_after_the_sweep", len(lost_after))
    claim("after the sweep: no acknowledged write was lost", not lost_after, f"{len(lost_after)}")
    claim("after the sweep: no resource went back a version",
          all(current[p][1] >= before_versions[p] for p in current), f"{completed[:5]}")
    after = vread_gaps()
    claim("after the sweep: every surviving version reads with vread, with no gap", not after, f"{after[:5]}")
    live = [pid for pid, (status, cur, _) in current.items() if status == 200]
    missing = []
    for pid in live[:SAMPLE]:
        ids, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{pid}-v{current[pid][1]}")
        if ids != [pid] or err:
            missing.append((pid, ids, err))
    claim("after the sweep: each surviving resource is found by its current identifier", not missing,
          f"{missing[:3]}")
    total, status = ftlib.count(base, tenant)
    claim("after the sweep: count is the surviving resources", total == len(live), f"{total} vs {len(live)}")
    hfs.stop()
    with open(os.path.join(cfg.out, f"{row}-ops-{cfg.run_id}.jsonl"), "w") as f:
        for op in ops:
            d = op.as_dict()
            d["survived"] = survived(op)
            d["sent"] = round(d["sent"] - t_kill, 4)
            d["acked"] = None if d["acked"] is None else round(d["acked"] - t_kill, 4)
            f.write(__import__("json").dumps(d) + "\n")
    return res.finish()


if __name__ == "__main__":
    sys.exit(main())
