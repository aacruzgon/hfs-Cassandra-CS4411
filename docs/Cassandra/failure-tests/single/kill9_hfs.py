#!/usr/bin/env python3
"""Helios killed with `kill -9` at a random point under write load (roadmap section 6, rows 1, 2, 5
and 6 "Helios killed"; ADR-sam-michaels-0006 RV17: "Row 8.1 keeps the `kill -9` scripts").

The precise kill points (after the intent, after the CAS, after the version row) are held by the
in-process crash tests (`crash_tests.rs`), which need a checkpoint compiled into the backend. A real
process can only be killed at a random point, so this script kills it FT_KILLS times (default 3),
each FT_KILL_MIN..FT_KILL_MAX s (default 3..10) into a load of FT_WRITERS clients (default 16), each
creating a Patient, updating it twice and deleting one in four. After each kill: the writes that
were in flight are read before any sweep (a CAS that applied is readable at once, section 6 row 2),
then the grace-0 sweep and consistency check run (RV19, RV22), then every acknowledged write must be
there, each history must have no gap, search must find each resource by its current version only,
and `count` must be right.
"""

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

SAMPLE = 400


def one_kill(cfg, res, rand, n):
    tenant = cfg.tenant(f"kill9-{n}")
    writers = int(os.environ.get("FT_WRITERS", "16"))
    after = rand.uniform(float(os.environ.get("FT_KILL_MIN", "3")), float(os.environ.get("FT_KILL_MAX", "10")))
    res.measure(f"kill{n}_after_seconds", round(after, 2))
    hfs = ftlib.Hfs(cfg, f"kill9-{n}", sweeper=False)
    hfs.start()
    base = hfs.base
    ops_by_writer = [[] for _ in range(writers)]
    stop = threading.Event()

    def writer(k, stop):
        i = 0
        while not stop.is_set():
            pid = f"w{k}-{i:05d}"
            steps = [("create", 1), ("update", 2), ("update", 3)] + ([("delete", 4)] if i % 4 == 3 else [])
            for kind, v in steps:
                if stop.is_set():
                    return  # between requests: no write is sent once the kill has come
                op = ftlib.Op(k, len(ops_by_writer[k]), kind, pid, v)
                ops_by_writer[k].append(op)
                op.sent = time.monotonic()
                if kind == "delete":
                    r = ftlib.request(base, "DELETE", f"/Patient/{pid}", tenant, timeout=30)
                    ok = r.status in (200, 204)
                else:
                    body = ftlib.patient(pid, f"v{v}", birth=f"19{60 + v}-01-01", gender=["male", "female", "other"][v - 1])
                    r = ftlib.request(base, "PUT", f"/Patient/{pid}", tenant, body, timeout=30)
                    ok = r.status in (200, 201) and r.etag_version() == v
                op.status = r.status
                if ok:
                    op.acked = time.monotonic()
                else:
                    return
            i += 1

    # When each writer stopped: one that stopped before the kill (its write failed) left hfs idle, and a
    # kill of an idle hfs is not a kill under write load.
    ended = {}

    def tracked(k, stop):
        try:
            writer(k, stop)
        finally:
            ended[k] = time.monotonic()

    threads = ftlib.run_writers(writers, tracked, stop)
    time.sleep(after)
    t_kill = time.monotonic()
    hfs.kill9()
    stop.set()
    for t in threads:
        t.join(60)
    # A writer still waiting for an answer could send its next write to the restarted hfs, which would
    # count as written before the kill: no restart until every writer has stopped.
    alive = sum(t.is_alive() for t in threads)
    if not res.check(f"kill{n}: every writer stopped before hfs restarted", not alive, f"{alive} still running"):
        return
    ops = [op for w in ops_by_writer for op in w]
    acked = [op for op in ops if op.acked is not None]
    inflight = [op for op in ops if op.acked is None]
    res.measure(f"kill{n}_acknowledged", len(acked))
    res.measure(f"kill{n}_in_flight", len(inflight))
    res.measure(f"kill{n}_in_flight_statuses", sorted({op.status for op in inflight}))
    # With no write acknowledged (every first PUT failed), the checks below would hold for an empty tenant.
    res.check(f"kill{n}: writes were acknowledged before the kill", acked, f"{len(acked)} acknowledged")
    early = sorted(k for k, t in ended.items() if t < t_kill)
    res.check(f"kill{n}: every writer was still writing when the kill came", not early,
              f"{len(early)} of {writers} stopped before it, last answers "
              f"{sorted({ops_by_writer[k][-1].status for k in early if ops_by_writer[k]}, key=str)}")
    ids = sorted({op.id for op in ops})

    # Before any sweep: what the in-flight writes left. An applied CAS is readable at once; its version
    # row and index rows may be missing until the sweep.
    hfs.start()
    pre = {"applied": 0, "not_applied": 0, "unknown": 0, "vread_missing": 0}
    for op in inflight:
        r = ftlib.request(base, "GET", f"/Patient/{op.id}", tenant)
        if r.status not in (200, 404, 410):
            pre["unknown"] += 1  # a failed read (a 503) shows neither
            continue
        cur = r.etag_version() if r.status == 200 else (op.version if r.status == 410 and op.kind == "delete" else 0)
        if op.kind == "delete":
            applied = r.status == 410
        else:
            applied = r.status == 200 and cur >= op.version
        pre["applied" if applied else "not_applied"] += 1
        if applied and op.kind != "delete":
            if ftlib.request(base, "GET", f"/Patient/{op.id}/_history/{op.version}", tenant).status != 200:
                pre["vread_missing"] += 1
    res.measure(f"kill{n}_before_sweep", pre)
    hfs.stop()

    ftlib.consistency_check(cfg, res, f"kill{n}")

    hfs.start()
    state = {}
    for pid in ids:
        r = ftlib.request(base, "GET", f"/Patient/{pid}", tenant)
        state[pid] = (r.status, r.etag_version() if r.status == 200 else None, r.json() if r.status == 200 else None)
    # Each writer sends one id's steps in order, so a delete sent for an id came after its updates.
    delete_sent = {op.id for op in ops if op.kind == "delete" and op.sent is not None}
    missing = []
    for op in acked:
        status, cur, _ = state[op.id]
        if op.kind == "delete":
            ok = status == 410
        else:
            ok = (status == 200 and cur >= op.version) or (status == 410 and op.id in delete_sent)
        if not ok:
            missing.append(op.as_dict())
    res.check(f"kill{n}: every acknowledged write is there", not missing, f"{len(missing)} e.g. {missing[:2]}")
    live = [pid for pid, s in state.items() if s[0] == 200]
    body_ok = all(state[p][2]["identifier"][0]["value"] == f"{p}-v{state[p][1]}" for p in live)
    res.check(f"kill{n}: every read body is its own version's", body_ok)
    gaps = []
    for pid in live:
        cur = state[pid][1]
        for v in range(1, cur + 1):
            if ftlib.request(base, "GET", f"/Patient/{pid}/_history/{v}", tenant).status != 200:
                gaps.append(f"{pid}/{v}")
    # A deleted id was deleted as its version 4, after versions 1 to 3 were acknowledged: they must read, and
    # the delete reads 410.
    deleted = [pid for pid, s in state.items() if s[0] == 410]
    for pid in deleted[:SAMPLE]:
        for v, want in ((1, 200), (2, 200), (3, 200), (4, 410)):
            status = ftlib.request(base, "GET", f"/Patient/{pid}/_history/{v}", tenant).status
            if status != want:
                gaps.append(f"{pid}/{v} {status}")
    res.check(f"kill{n}: every version reads with vread, up to the current one or a deleted id's delete (410)",
              not gaps, f"{gaps[:5]}")
    wrong = []
    for pid in live[:SAMPLE]:
        cur = state[pid][1]
        # A search that failed (a 503, an OperationOutcome) found nothing: it is a failure, not a match or
        # an empty result.
        found, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{pid}-v{cur}")
        if found != [pid] or err:
            wrong.append((pid, "current", found, err))
        if cur > 1:
            found, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{pid}-v{cur - 1}")
            if found or err:
                wrong.append((pid, "earlier", found, err))
    res.check(f"kill{n}: search finds each live resource by its current version only", not wrong, f"{wrong[:3]}")
    gone = []
    for pid in deleted[:SAMPLE]:
        found, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{pid}-v3")
        if found or err:
            gone.append((pid, found, err))
    res.check(f"kill{n}: search finds no deleted resource", not gone, f"{gone[:3]}")
    total, status = ftlib.count(base, tenant)
    res.check(f"kill{n}: count is the live resources", total == len(live), f"{total} vs {len(live)} ({status})")
    hfs.stop()


def main():
    cfg = ftlib.Config()
    res = ftlib.Result(cfg, "kill9", "Helios killed with kill -9 at a random point under write load")
    rand, seed = ftlib.rng(cfg, "kill9")
    res.measure("seed", seed)
    for n in range(1, int(os.environ.get("FT_KILLS", "3")) + 1):
        one_kill(cfg, res, rand, n)
    return res.finish()


if __name__ == "__main__":
    sys.exit(main())
