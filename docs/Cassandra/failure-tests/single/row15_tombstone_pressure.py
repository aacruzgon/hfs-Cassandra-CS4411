#!/usr/bin/env python3
"""Row 15, "Tombstone pressure", on the single node (roadmap section 6), in two variants.

Section 6: "10 minutes of update load on one resource type, then `count` and a date scan" ->
"Tombstones scanned per read recorded; no `TombstoneOverwhelmingException`; numbers feed section 7".

Measured on #193: the outcome depends on the update rate, not only on the 10 minutes. Every update
leaves tombstones in its type's `resources_by_type` partition, which `count` reads, and they stay for
`gc_grace_seconds` (3 h, schema.cql). So once about 100,000 updates of one type fall inside 3 h,
`count` passes `tombstone_failure_threshold` (100,000) and fails, as ADR-aacruzgon-0027 G8 predicts.
Alan's decision on #193:

- `row15` (the default) updates at FT_RATE per second in all (default 100) for FT_DURATION seconds
  (default 600), then checks that `count` answers 200, the date scan pages to its end, and no read
  was aborted for tombstones.
- `row15limit` (FT_ROW15_LIMIT=1) updates as fast as the clients go (FT_RATE default 0, no limit; about
  775 per second on an Apple-silicon Mac) and runs `count` every FT_PROBE seconds (default 10) until it
  fails, for at most FT_DURATION seconds. It checks that the failure is clean: every 503 an
  OperationOutcome with issue code `transient` and `Retry-After: 5` (clean_503, today's answer), within
  FT_COUNT_BOUND seconds (default 30), never a 500 or no answer; that hfs and the node log tie it to the tombstone threshold; and that hfs keeps answering
  other requests. It measures the update count and tombstones at which it happened (section 7's first
  trigger, ADR-aacruzgon-0027 G8). Whether the OperationOutcome names the tombstone limit is a record
  line: today it does not ("Cassandra cannot serve the request right now", errors.rs `unavailable()`).

Both create FT_RESOURCES Patients (default 1000) through hfs, then FT_CLIENTS clients (default 8) update
random ones, changing `birthDate` and `gender` each time. Both run on the shipped commit-log mode,
`periodic` (ftlib.set_commitlog_sync, after row 14's `batch` variant), since `batch` would slow the load.
"""

import os
import re
import sys
import threading
import time
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

TABLES = ["resources_by_type", "date_index", "date_index_by_end"]
# hfs logs the read failure's reason with the 503 (errors.rs, `map_driver_error`); the node logs the
# abort (StorageProxy, "Scanned over 100001 tombstones during query").
HFS_TOMBSTONE_REASON = "READ_TOO_MANY_TOMBSTONES"
TOMBSTONE_FAILURE_THRESHOLD = 100000  # docker/cassandra/docker-compose.yml, "Unchanged"
# The abort names its query, so it is matched to this row's tenant, as NODE_WARN is.
NODE_ABORT = re.compile(r"Scanned over (\d+) tombstones during query 'SELECT .* FROM "
                        r"helios\.resources_by_type WHERE tenant_id = '([^']+)'")
# The hfs log line's leading UTC timestamp, e.g. 2026-12-04T16:02:56.911608Z.
HFS_LOG_TIME = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)Z")
# The node's tombstone_warn_threshold line for a read that succeeded: exact, where `tablestats`'s
# "Maximum tombstones per slice" is a histogram bucket (88,148, then 105,778).
NODE_WARN = re.compile(r"Read (\d+) live rows and (\d+) tombstone cells for query SELECT .* FROM "
                       r"helios\.resources_by_type WHERE tenant_id = '([^']+)'")


def clean_503(r):
    """A clean answer past the limit: 503, an OperationOutcome with issue code `transient`, and
    `Retry-After: 5`. Pins today's answer (crates/rest/src/error.rs). Both mislead for this condition,
    which lasts until the tombstones pass gc_grace_seconds (3 h) and compact, so a retry in 5 s meets the
    same tombstones. Alan decided (2026-12-04) to report the gap in Step 8 and fix it after Step 8 with a
    distinct issue code and retry time carried through the shared error types (own PR and ADR); this and
    expected/row15limit.txt change with that fix."""
    body = r.json() or {}
    issue = (body.get("issue") or [{}])[0] if isinstance(body, dict) else {}
    retry_after = r.headers.get("Retry-After") or r.headers.get("retry-after")
    return (r.status == 503 and body.get("resourceType") == "OperationOutcome" and issue.get("code") == "transient"
            and retry_after == "5")


def main():
    cfg = ftlib.Config()
    limit = os.environ.get("FT_ROW15_LIMIT", "") == "1"
    row = "row15limit" if limit else "row15"
    title = ("Tombstone pressure past the limit (updates as fast as the clients go, until count fails)" if limit
             else "Tombstone pressure (update load on one type at a set rate, then count and a date scan)")
    res = ftlib.Result(cfg, row, title)
    tenant = cfg.tenant(row)
    n = int(os.environ.get("FT_RESOURCES", "1000"))
    clients = int(os.environ.get("FT_CLIENTS", "8"))
    duration = float(os.environ.get("FT_DURATION", "600"))
    rate = float(os.environ.get("FT_RATE", "0" if limit else "100"))
    probe_every = float(os.environ.get("FT_PROBE", "10" if limit else "60"))
    bound = float(os.environ.get("FT_COUNT_BOUND", "30"))
    rand, seed = ftlib.rng(cfg, row)
    res.measure("seed", seed)
    res.measure("resources", n)
    res.measure("clients", clients)
    res.measure("duration_seconds", duration)
    res.measure("rate_limit_per_s", rate or "none")
    res.measure("node_restart_for_commitlog_sync_seconds", ftlib.set_commitlog_sync(cfg, "periodic"))
    res.check("the node runs the shipped commit-log mode (periodic)",
              ftlib.node_settings(cfg).get("commitlog_sync") == "periodic")
    wall_start = time.time()
    hfs = ftlib.Hfs(cfg, row)
    hfs.start()
    base = hfs.base
    try:
        bad = 0
        for k in range(n):
            r = ftlib.request(base, "PUT", f"/Patient/t{k:05d}", tenant, ftlib.patient(f"t{k:05d}", "v1"))
            bad += r.status not in (200, 201)
        res.check("setup: every create answered 2xx", bad == 0, f"{bad}")

        statuses = Counter()
        lock = threading.Lock()
        stop = threading.Event()
        interval = clients / rate if rate > 0 else 0.0

        def updater(k, stop):
            local = __import__("random").Random(seed + k)
            nxt = time.monotonic()
            while not stop.is_set():
                pid = f"t{local.randrange(n):05d}"
                year = 1930 + local.randrange(80)
                body = ftlib.patient(pid, f"u{local.randrange(10**9)}", birth=f"{year}-0{1 + local.randrange(9)}-1{local.randrange(10)}",
                                     gender=["male", "female", "other", "unknown"][local.randrange(4)])
                r = ftlib.request(base, "PUT", f"/Patient/{pid}", tenant, body, timeout=60)
                with lock:
                    statuses[r.status] += 1
                if interval:
                    nxt += interval
                    time.sleep(max(0.0, nxt - time.monotonic()))

        def updates():
            with lock:
                return sum(statuses.values())

        def timed_count():
            """The count's answer, its seconds, and its wall-clock window (to find its hfs log line)."""
            t, wall = time.monotonic(), time.time()
            r = ftlib.request(base, "GET", "/Patient?_summary=count", tenant, timeout=120.0)
            return r, round(time.monotonic() - t, 2), (round(wall, 3), round(time.time(), 3))

        t0 = time.monotonic()
        threads = ftlib.run_writers(clients, updater, stop)
        probes, failed = [], None
        next_probe = t0 + probe_every
        while time.monotonic() - t0 < duration:
            time.sleep(min(1.0, max(0.0, t0 + duration - time.monotonic())))
            if time.monotonic() < next_probe:
                continue
            next_probe += probe_every
            done = updates()
            r, secs, wall = timed_count()
            rbt = ftlib.tablestats(cfg, "resources_by_type")
            probes.append({"t": round(time.monotonic() - t0), "updates": done, "status": r.status, "seconds": secs,
                           "wall": wall,
                           "count": (r.json() or {}).get("total") if r.status == 200 else None,
                           "rbt_max_tombstones_per_slice": rbt.get("max_tombstones_per_slice")})
            print(f"probe: {probes[-1]}", flush=True)
            if limit and r.status != 200:
                failed = r
                break

        # row15limit creates one more Patient after the limit, which the date scan then finds too.
        expected, limit_counts = n, []
        if limit:
            created, limit_counts = after_limit(res, cfg, base, tenant, probes, failed, timed_count, bound)
            expected += created
        stop.set()
        for t in threads:
            t.join(90)
        elapsed = time.monotonic() - t0
        total_updates = updates()
        res.measure("updates", total_updates)
        res.measure("update_rate_per_s", round(total_updates / elapsed, 1))
        res.measure("update_statuses", dict(sorted(statuses.items())))
        res.measure("probes", probes)
        res.check("load: every update answered 200, or 409 after the retry budget",
                  set(statuses) <= {200, 409}, f"{dict(statuses)}")

        if not limit:
            r, secs, _ = timed_count()
            total = (r.json() or {}).get("total") if r.status == 200 else None
            res.measure("count_status", r.status)
            res.measure("count_seconds", secs)
            res.check(f"count answers 200 with {n}", r.status == 200 and total == n, f"{total} ({r.status})")
        t1 = time.monotonic()
        scan = []
        found, pages, err = ftlib.search_ids(base, tenant, "birthdate=ge1900-01-01", page=100, responses=scan)
        res.measure("date_scan_seconds", round(time.monotonic() - t1, 1))
        res.measure("date_scan_pages", dict(Counter(pages)))
        whole = err is None and len(found) == expected and len(set(found)) == expected
        if limit:
            # Past the limit the date scan may hit it too (date_index_by_end holds a tombstone per update);
            # either way the answer must be clean.
            res.measure("date_scan_ended_in", "200s to its end" if whole else f"{pages[-1:]}")
            res.check("date scan pages to its end, or ends in a clean 503",
                      whole or (pages and set(pages[:-1]) <= {200} and clean_503(scan[-1])),
                      f"{len(found)} ids, pages {Counter(pages)}, error {err}")
        else:
            res.check(f"date scan pages to its end and returns the {n} Patients once each", whole,
                      f"{len(found)} ids, {len(set(found))} distinct, pages {Counter(pages)}, error {err}")
        for table in TABLES:
            res.measure(f"tablestats_{table}", ftlib.tablestats(cfg, table))
        lines = ftlib.node_logs(cfg, wall_start).splitlines()
        aborts = [l for l in lines if "Scanned over" in l or "TombstoneOverwhelmingException" in l]
        warnings = [l for l in lines if "tombstone cells" in l]
        res.measure("node_log_tombstone_warnings", len(warnings))
        res.measure("node_log_tombstone_aborts", len(aborts))
        for line in warnings[-2:] + aborts[-2:]:
            res.note(line.strip()[:400])
        hfs_reasons = [l for l in open(hfs.log_path, errors="replace") if HFS_TOMBSTONE_REASON in l]
        res.measure("hfs_log_read_too_many_tombstones", len(hfs_reasons))
        # The node's tombstone_warn_threshold lines for this tenant's resources_by_type reads: exact counts.
        # An aborted read logs the warning too, with 100,001: a read that succeeded scanned at most 100,000.
        scanned = [int(m.group(2)) for l in warnings for m in [NODE_WARN.search(l)] if m and m.group(3) == tenant]
        most = max((t for t in scanned if t <= TOMBSTONE_FAILURE_THRESHOLD), default=None)
        if limit:
            fails = [c for c in limit_counts if c["status"] == 503]
            unmatched = match_hfs_log(hfs_reasons, fails)
            res.check("hfs logged the tombstone threshold (READ_TOO_MANY_TOMBSTONES) for each 503 count, "
                      "within its request's time", bool(fails) and not unmatched,
                      f"{len(fails) - len(unmatched)} of {len(fails)} 503s matched; unmatched {unmatched[:3]}")
            res.measure("limit_tombstones_most_in_a_successful_resources_by_type_read", most)
            mine = [m for l in aborts for m in [NODE_ABORT.search(l)] if m and m.group(2) == tenant]
            res.measure("node_log_abort_scanned_tombstones", sorted({int(m.group(1)) for m in mine}))
            res.check("the node log has the tombstone abort for this tenant's resources_by_type "
                      "('Scanned over N tombstones during query')",
                      bool(mine), f"{len(mine)} of {len(aborts)} aborts")
        else:
            # Section 6 asks only for tombstones per read recorded, which tablestats gives as a histogram
            # bucket; the node's warnings give the exact number when a read passes tombstone_warn_threshold.
            res.measure("tombstones_most_in_a_resources_by_type_read", most)
            res.check("no read aborted for tombstones (node log, hfs log)", not aborts and not hfs_reasons,
                      f"node {len(aborts)}, hfs {len(hfs_reasons)}")
    finally:
        hfs.stop()
    if limit:
        # The post-suite check scans every partition of resources_by_type, so past the limit it fails on
        # this row's tombstones by construction (row15 records it); not run here.
        res.note("post-suite check not run: this tenant is past tombstone_failure_threshold on purpose")
    else:
        # Not a row 15 check: the post-suite check scans every partition of resources_by_type and the
        # index tables, so it reads this row's tombstones too. Recorded, so the log says whether the check
        # can still run on this node.
        ftlib.consistency_check(cfg, res, "after", as_check=False)
    return res.finish()


def after_limit(res, cfg, base, tenant, probes, failed, timed_count, bound):
    """row15limit, once `count` failed (or the load ran its whole duration): the limit's measures, and
    whether the failure is clean and the server keeps answering. The load is still running. Returns
    the number of Patients it created (1, or 0 if the create failed) and every count it made."""
    res.check("count reached the tombstone limit under the load and answered 503",
              failed is not None and failed.status == 503,
              "no failure within FT_DURATION" if failed is None else f"{failed.status} {failed.body[:200]}")
    counts = [dict(p) for p in probes]
    # Two more counts: the failure stays, and stays clean.
    later = []
    for _ in range(2):
        r, secs, wall = timed_count()
        counts.append({"status": r.status, "seconds": secs, "wall": wall})
        later.append(r)
    res.measure("limit_counts", [{"status": c["status"], "seconds": c["seconds"]} for c in counts])
    ok_before = [p for p in probes if p["status"] == 200]
    if failed is not None:
        res.measure("limit_updates_last_200", ok_before[-1]["updates"] if ok_before else 0)
        res.measure("limit_updates_first_503", probes[-1]["updates"])
        res.measure("limit_seconds_first_503", probes[-1]["t"])
        res.measure("limit_rbt_max_tombstones_per_slice_last_200",
                    ok_before[-1]["rbt_max_tombstones_per_slice"] if ok_before else None)
    res.check("every count answered 200 or 503, never a 500 or no answer",
              all(c["status"] in (200, 503) for c in counts), f"{Counter(c['status'] for c in counts)}")
    res.check(f"every count answered within {bound:.0f} s", all(c["seconds"] <= bound for c in counts),
              f"max {max(c['seconds'] for c in counts)} s")
    res.check("after the limit, count keeps answering 503", [c["status"] for c in counts[-2:]] == [503, 503],
              f"{[c['status'] for c in counts[-2:]]}")
    body = (failed.json() or {}) if failed is not None else {}
    issue = (body.get("issue") or [{}])[0]
    retry_after = failed.headers.get("Retry-After") or failed.headers.get("retry-after") if failed else None
    res.measure("limit_503_issue", {"code": issue.get("code"), "diagnostics": issue.get("diagnostics"),
                                    "details": issue.get("details"), "retry_after": retry_after})
    res.measure("limit_503_body", failed.body[:400] if failed is not None else None)
    # Every 503, the first and the two after it (clean_503 pins today's answer).
    fives = [r for r in ([failed] if failed is not None else []) + later if r.status == 503]
    res.check("every 503 is an OperationOutcome (issue code transient) with Retry-After: 5",
              fives and all(clean_503(r) for r in fives),
              f"{[(r.body[:150], r.headers.get('Retry-After') or r.headers.get('retry-after')) for r in fives]}")
    res.record("the 503's OperationOutcome names the tombstone limit",
               "tombstone" in (failed.body.lower() if failed is not None else ""),
               f"{(failed.body[:300] if failed is not None else '')!r}")
    # The server keeps answering everything that does not read this type's resources_by_type partition.
    probe_id = "probe-after-limit"
    answers = {
        "metadata": ftlib.request(base, "GET", "/metadata", tenant).status,
        "read": ftlib.request(base, "GET", "/Patient/t00000", tenant).status,
        "create": ftlib.request(base, "PUT", f"/Patient/{probe_id}", tenant, ftlib.patient(probe_id, "v1")).status,
    }
    ids, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{probe_id}-v1")
    answers["search by identifier"] = "found" if ids == [probe_id] else f"{ids} {err}"
    other, other_status = ftlib.count(base, tenant.replace("row15limit", "row15limit-other"))
    answers["another tenant's count"] = other_status
    res.measure("limit_other_requests", answers)
    res.check("hfs keeps answering other requests: metadata, a read, a create, a search, another tenant's count",
              answers == {"metadata": 200, "read": 200, "create": 201, "search by identifier": "found",
                          "another tenant's count": 200}, f"{answers}")
    return (1 if answers["create"] in (200, 201) else 0), counts


def match_hfs_log(lines, fails, slack=1.0):
    """Each 503 count must have its own hfs log line: operation="count" with READ_TOO_MANY_TOMBSTONES,
    stamped within the request's wall-clock window (plus `slack` seconds each side). Returns the windows
    of the 503s that found no line; a line serves one 503 only."""
    import datetime
    stamps = []
    for line in lines:
        m = HFS_LOG_TIME.match(line)
        if m and 'operation="count"' in line:
            when = datetime.datetime.fromisoformat(m.group(1)).replace(tzinfo=datetime.timezone.utc)
            stamps.append(when.timestamp())
    unmatched = []
    for c in fails:
        start, end = c["wall"]
        hit = next((s for s in stamps if start - slack <= s <= end + slack), None)
        if hit is None:
            unmatched.append(c["wall"])
        else:
            stamps.remove(hit)
    return unmatched


if __name__ == "__main__":
    sys.exit(main())
