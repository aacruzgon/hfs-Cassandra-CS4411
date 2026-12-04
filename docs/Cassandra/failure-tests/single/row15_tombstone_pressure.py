#!/usr/bin/env python3
"""Row 15, "Tombstone pressure", on the single node (roadmap section 6).

Section 6: "10 minutes of update load on one resource type, then `count` and a date scan" ->
"Tombstones scanned per read recorded; no `TombstoneOverwhelmingException`; numbers feed section 7".

Creates FT_RESOURCES Patients (default 1000) through hfs, then FT_CLIENTS clients (default 8) update
random ones for FT_DURATION seconds (default 600), changing `birthDate` and `gender` each time, at
FT_RATE updates per second in all (default 0: as fast as the clients go). Every FT_PROBE seconds
(default 60) it runs `count` and records its status and `tablestats`. After the load: `count`, a
`birthdate` scan paged to its end, `tablestats` of `resources_by_type`, `date_index` and
`date_index_by_end`, and the node log's tombstone warnings and `TombstoneOverwhelmingException`s.
Section 7's first trigger is above 1,000 tombstones per read; Cassandra fails a read at 100,000
(`tombstone_failure_threshold`, docker/cassandra/docker-compose.yml).
"""

import os
import sys
import threading
import time
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

TABLES = ["resources_by_type", "date_index", "date_index_by_end"]


def main():
    cfg = ftlib.Config()
    res = ftlib.Result(cfg, "row15", "Tombstone pressure (update load on one type, then count and a date scan)")
    tenant = cfg.tenant("row15")
    n = int(os.environ.get("FT_RESOURCES", "1000"))
    clients = int(os.environ.get("FT_CLIENTS", "8"))
    duration = float(os.environ.get("FT_DURATION", "600"))
    rate = float(os.environ.get("FT_RATE", "0"))
    probe_every = float(os.environ.get("FT_PROBE", "60"))
    rand, seed = ftlib.rng(cfg, "row15")
    res.measure("seed", seed)
    res.measure("resources", n)
    res.measure("clients", clients)
    res.measure("duration_seconds", duration)
    res.measure("rate_limit_per_s", rate or "none")
    wall_start = time.time()
    hfs = ftlib.Hfs(cfg, "row15")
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

        t0 = time.monotonic()
        threads = ftlib.run_writers(clients, updater, stop)
        probes = []
        next_probe = t0 + probe_every
        while time.monotonic() - t0 < duration:
            time.sleep(min(1.0, max(0.0, t0 + duration - time.monotonic())))
            if time.monotonic() >= next_probe:
                next_probe += probe_every
                total, st = ftlib.count(base, tenant)
                rbt = ftlib.tablestats(cfg, "resources_by_type")
                with lock:
                    done = sum(statuses.values())
                probes.append({"t": round(time.monotonic() - t0), "updates": done, "count": total, "status": st,
                               "rbt_max_tombstones_per_slice": rbt.get("max_tombstones_per_slice")})
                print(f"probe: {probes[-1]}", flush=True)
        stop.set()
        for t in threads:
            t.join(90)
        elapsed = time.monotonic() - t0
        updates = sum(statuses.values())
        res.measure("updates", updates)
        res.measure("update_rate_per_s", round(updates / elapsed, 1))
        res.measure("update_statuses", dict(sorted(statuses.items())))
        res.measure("probes", probes)
        res.check("load: every update answered 200, or 409 after the retry budget",
                  set(statuses) <= {200, 409}, f"{dict(statuses)}")

        total, st = ftlib.count(base, tenant)
        res.measure("count_status", st)
        res.check(f"count answers 200 with {n}", st == 200 and total == n, f"{total} ({st})")
        t1 = time.monotonic()
        found, pages, err = ftlib.search_ids(base, tenant, "birthdate=ge1900-01-01", page=100)
        res.measure("date_scan_seconds", round(time.monotonic() - t1, 1))
        res.measure("date_scan_pages", len(pages))
        res.check(f"date scan pages to its end and returns the {n} Patients once each",
                  err is None and len(found) == n and len(set(found)) == n,
                  f"{len(found)} ids, {len(set(found))} distinct, pages {Counter(pages)}, error {err}")
        for table in TABLES:
            res.measure(f"tablestats_{table}", ftlib.tablestats(cfg, table))
        # A read past tombstone_failure_threshold throws TombstoneOverwhelmingException on the replica, which
        # logs "Scanned over N tombstones ... query aborted" and answers the coordinator READ_TOO_MANY_TOMBSTONES;
        # hfs logs that reason with the 503 (`errors.rs`). Any of the three counts.
        log = ftlib.node_logs(cfg, wall_start)
        lines = log.splitlines()
        overwhelmed = [l for l in lines if "TombstoneOverwhelmingException" in l
                       or ("Scanned over" in l and "tombstones" in l) or "READ_TOO_MANY_TOMBSTONES" in l]
        warnings = [l for l in lines if "tombstone cells" in l]
        res.measure("node_log_tombstone_warnings", len(warnings))
        for line in warnings[-2:] + overwhelmed[-2:]:
            res.note(line.strip()[:400])
        hfs_aborts = sum("READ_TOO_MANY_TOMBSTONES" in l for l in open(hfs.log_path, errors="replace"))
        res.measure("node_log_tombstone_aborts", len(overwhelmed))
        res.measure("hfs_log_read_too_many_tombstones", hfs_aborts)
        res.check("no TombstoneOverwhelmingException (node log, hfs log)", not overwhelmed and hfs_aborts == 0,
                  f"node {len(overwhelmed)}, hfs {hfs_aborts}")
    finally:
        hfs.stop()
    # Not a row 15 check: the post-suite check scans every partition of resources_by_type, so it reads this
    # row's tombstones too. Recorded, so the log says whether the check can still run on this node.
    ftlib.consistency_check(cfg, res, "after", as_check=False)
    return res.finish()


if __name__ == "__main__":
    sys.exit(main())
