#!/usr/bin/env python3
"""Row 13, "Restart", on the single node (roadmap section 6).

Section 6: "Cassandra stopped cleanly (`nodetool drain`, then stop) and started" -> "Every resource
and version survives; search unchanged".

Loads FT_RESOURCES Patients (default 60) through hfs, each with three versions, and deletes one in
ten. Records every read, every vread, the count and five searches (token, date, `_lastUpdated`, the
unfiltered search, a deleted resource's identifier). Then `nodetool drain`, `docker stop`, `docker
start`, and the same reads through the same hfs process, which must reconnect on its own. Compares.
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402


def snapshot(base, tenant, ids, started_iso):
    snap = {"read": {}, "vread": {}}
    for pid in ids:
        r = ftlib.request(base, "GET", f"/Patient/{pid}", tenant)
        snap["read"][pid] = (r.status, r.body if r.status == 200 else "")
        for v in (1, 2, 3, 4):
            r = ftlib.request(base, "GET", f"/Patient/{pid}/_history/{v}", tenant)
            snap["vread"][f"{pid}/{v}"] = (r.status, r.body if r.status == 200 else "")
    snap["count"] = ftlib.count(base, tenant)
    searches = {
        "token": "gender=female",
        "date": "birthdate=ge1990-01-01",
        "lastUpdated": f"_lastUpdated=ge{started_iso}",
        "unfiltered": "",
        "deleted-identifier": f"identifier=urn:ft|{ids[0]}-v2",
    }
    snap["search"] = {}
    for name, q in searches.items():
        found, statuses, err = ftlib.search_ids(base, tenant, q, page=25)
        snap["search"][name] = (sorted(found), err)
    return snap


def main():
    cfg = ftlib.Config()
    res = ftlib.Result(cfg, "row13", "Restart (nodetool drain, stop, start)")
    tenant = cfg.tenant("row13")
    n = int(os.environ.get("FT_RESOURCES", "60"))
    hfs = ftlib.Hfs(cfg, "row13")
    hfs.start()
    base = hfs.base
    try:
        started_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 5))
        ids = [f"r{k:03d}" for k in range(n)]
        bad = 0
        for k, pid in enumerate(ids):
            for v in (1, 2, 3):
                body = ftlib.patient(pid, f"v{v}", birth=f"{1970 + (k + v) % 40}-0{1 + v}-15",
                                     gender=["male", "female", "other"][(k + v) % 3])
                r = ftlib.request(base, "PUT", f"/Patient/{pid}", tenant, body)
                bad += r.status not in (200, 201)
            if k % 10 == 0:
                bad += ftlib.request(base, "DELETE", f"/Patient/{pid}", tenant).status not in (200, 204)
        res.check("load: every write answered 2xx", bad == 0, f"{bad} failed")
        before = snapshot(base, tenant, ids, started_iso)
        deleted = [p for p in ids[::10]]
        res.check("before: deleted resources read 410",
                  all(before["read"][p][0] == 410 for p in deleted))
        res.check("before: live resources read 200",
                  all(before["read"][p][0] == 200 for p in ids if p not in deleted))
        # The loaded history itself, so that the comparison after the restart compares a history that was
        # there (two 404s compare equal): versions 1-3 each with its own body, version 4 404 for a live id
        # and the delete (410) for a deleted one.
        history = []
        for pid in ids:
            for v in (1, 2, 3):
                status, body = before["vread"][f"{pid}/{v}"]
                value = ((json.loads(body).get("identifier") or [{}])[0].get("value")) if status == 200 else None
                if value != f"{pid}-v{v}":
                    history.append((pid, v, status, value))
            status, want = before["vread"][f"{pid}/4"][0], 410 if pid in deleted else 404
            if status != want:
                history.append((pid, 4, status, f"want {want}"))
        res.check("before: vread of versions 1-3 answers each version's body, of version 4 404 for a live id "
                  "and 410 for a deleted one", not history, f"{len(history)} e.g. {history[:5]}")
        res.check("before: count is the live resources", before["count"][0] == n - len(deleted),
                  f"{before['count']}")
        res.check("before: every search answered", all(e is None for _, e in before["search"].values()),
                  f"{before['search']}")

        t0 = time.time()
        ftlib.nodetool(cfg, "drain")
        res.measure("drain_seconds", round(time.time() - t0, 1))
        t1 = time.time()
        ftlib.docker("stop", cfg.container)
        ftlib.docker("start", cfg.container)
        res.measure("cql_back_seconds", ftlib.wait_cql(cfg))
        replayed = ftlib.replayed_mutations(ftlib.node_logs(cfg, t1))
        res.measure("commitlog_replayed_mutations", replayed)

        # hfs reconnects by itself (driver recovery); give it up to 180 s. The probe reads a live id, or a
        # missing one (404) when every id was deleted (FT_RESOURCES=1), so it still reads the node.
        live = [p for p in ids if p not in deleted]
        probe, want = (live[0], 200) if live else ("none", 404)
        deadline, back = time.time() + 180, None
        while time.time() < deadline:
            if ftlib.request(base, "GET", f"/Patient/{probe}", tenant).status == want:
                back = round(time.time() - t1, 1)
                break
            time.sleep(1)
        res.check("hfs serves reads again without a restart", back is not None)
        res.measure("hfs_back_seconds_after_stop", back)
        after = snapshot(base, tenant, ids, started_iso)

        diff_read = [p for p in ids if before["read"][p] != after["read"][p]]
        diff_vread = [k for k in before["vread"] if before["vread"][k] != after["vread"][k]]
        res.check("after: every read is unchanged (body, version, 410s)", not diff_read, f"{diff_read[:5]}")
        res.check("after: every vread is unchanged (versions 1-4: 404 for a live id's 4, the delete for a deleted id's)", not diff_vread,
                  f"{diff_vread[:5]}")
        res.check("after: count is unchanged", after["count"] == before["count"],
                  f"{before['count']} -> {after['count']}")
        for name in before["search"]:
            res.check(f"after: search {name} is unchanged", after["search"][name] == before["search"][name],
                      f"{before['search'][name]} -> {after['search'][name]}")
    finally:
        hfs.stop()
    ftlib.consistency_check(cfg, res, "after")
    return res.finish()


if __name__ == "__main__":
    sys.exit(main())
