#!/usr/bin/env python3
"""Row 9, "Revive missed by one replica (G39)" (roadmap section 6), on the cluster.

Fault: node 3 stopped during a revive; the revive's hints on nodes 1 and 2
truncated (the hint lost); any tombstone the revive left purged on nodes 1
and 2 (gc_grace_seconds 0 on resources for the compaction, then restored);
node 3 started again without repair.

Expected: "read returns the live resource and its next update applies; no
resources tombstone exists to purge" (walkthrough G39: the revive writes
deleted_at = 0, a newer cell, never a tombstone).

The fault is checked, not assumed: the hints are listed before and after the
truncation, and node 3's own copy is read at ONE from node 3 (its own
replica first by proximity) before any quorum read could repair it. Then node
2 is stopped, so every quorum read and the next update's Paxos round must use
nodes 1 and 3, and node 3's stale copy takes part in every reconciliation.

Control, in the same window: a row of another tenant revived the way
ADR-aacruzgon-0024 first allowed (SET deleted_at = null, a cell tombstone),
written in raw CQL. Its revive must show as a tombstone in node 1's sstable
and, after the purge and node 3's return, read back at QUORUM as deleted: the
resurrection G39 describes, which shows the harness can see the failure.
"""

import argparse
import json
import sys
import time

import ftlib

EXPECTED = ("On the cluster: one node stopped during a revive, with its hint lost; the revive's cell purged on the "
            "others; the node restarted without repair. read returns the live resource and its next update applies; "
            "no resources tombstone exists to purge")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    r = ftlib.Report("row 9", "Revive missed by one replica (G39)", a.out, EXPECTED)
    c, h = ftlib.Cluster(r), ftlib.Hfs(r)
    ten, ctl = ftlib.tenant("row9"), ftlib.tenant("row9-ctl")
    ctl_id = "g39-control"
    state = {"gc_grace": None, "altered": False}

    def where(t, rid):
        return f"tenant_id = '{t}' AND resource_type = 'Patient' AND id = '{rid}'"

    def cql_ok(n, stmt, what):
        rc, out = c.cql(n, stmt)
        ok = rc == 0 and "Error" not in out and "Exception" not in out
        r.log(f"cql on node {n} ({what}): exit {rc} {out.strip()[-200:]}")
        if not ok:
            raise RuntimeError(f"{what} failed: {out[-300:]}")

    def local_view(n, t, rid, label):
        """Node n's own copy: read at ONE with node n as coordinator, traced."""
        rc, out = c.cql(n, f"CONSISTENCY ONE;\nTRACING ON;\nSELECT JSON version_id, toUnixTimestamp(deleted_at) AS deleted_at "
                           f"FROM resources WHERE {where(t, rid)};\n")
        with open(f"{a.out}/node{n}-read-at-one-{label}.txt", "w") as f:
            f.write(out)
        for line in out.splitlines():
            s = line.strip()
            if s.startswith("{") and s.endswith("}"):
                return json.loads(s)
        return None

    def body():
        ftlib.preflight(r, c, h)
        # Live, then deleted, with every node up.
        resp, rid = h.create(ten, "row9-v1", phase="setup")
        if resp.status != 201:
            raise ftlib.NotReady(f"create answered {resp.status}")
        d = h.delete(ten, rid, phase="setup")
        g = h.get(ten, rid, phase="setup")
        if d.status not in (200, 204) or g.status != 410:
            raise ftlib.NotReady(f"delete answered {d.status}, then read {g.status}, not 410")
        t1 = int(time.time() * 1e6)
        cql_ok(1, f"CONSISTENCY QUORUM;\nINSERT INTO resources (tenant_id, resource_type, id, version_id, deleted_at, last_updated) "
                  f"VALUES ('{ctl}', 'Patient', '{ctl_id}', 2, '2026-01-01 00:00:00+0000', '2026-01-01 00:00:00+0000') "
                  f"USING TIMESTAMP {t1};\n", "control row, deleted")

        # Node 3 down; the revive goes to nodes 1 and 2 and is hinted for 3.
        r.event("stop", node=3)
        c.docker("stop", 3)
        down = c.wait_state(3, "DN", from_n=1, timeout=120)
        r.log(f"node 1 sees node 3 DN after {down} s")
        rv = h.put(ten, rid, "row9-v3", phase="revive")
        r.check("the revive through hfs answers 201 with version 3", rv.status == 201 and rv.version == 3,
                f"{rv.status}, version {rv.version}")
        cql_ok(1, f"CONSISTENCY QUORUM;\nUPDATE resources USING TIMESTAMP {t1 + 1000} SET deleted_at = null, version_id = 3 "
                  f"WHERE {where(ctl, ctl_id)};\n", "control row, revived with deleted_at = null")
        hints_before = {n: c.nodetool(n, "listpendinghints")[1].strip() for n in (1, 2)}
        r.measure("pending_hints_before_truncate", hints_before)
        r.check("nodes 1 and 2 hold hints for node 3 after the revive",
                any(c.ip(3) in v or "Host ID" in v for v in hints_before.values()), json.dumps(hints_before), level="info")
        for n in (1, 2):
            c.nodetool(n, "truncatehints")
        hints_after = {n: c.nodetool(n, "listpendinghints")[1].strip() for n in (1, 2)}
        r.measure("pending_hints_after_truncate", hints_after)
        r.check("no hint left on nodes 1 and 2 (the hint is lost)",
                all("This node does not have any pending hints" in v or not v for v in hints_after.values()),
                json.dumps(hints_after))

        # Tombstones written by the revive: none for the real row, one for the control.
        tomb = c.deletions_in_sstables(1, "resources", [rid, ctl_id])
        r.measure("deletion_in_node1_sstables", tomb)
        r.check("the revive through hfs left no tombstone in resources (node 1's sstables)", tomb.get(rid) is False,
                f"{rid}: {tomb.get(rid)}")
        r.check("control: the deleted_at = null revive left a tombstone (the harness sees one)", tomb.get(ctl_id) is True,
                f"{ctl_id}: {tomb.get(ctl_id)}")

        # Purge on nodes 1 and 2: gc_grace_seconds 0 for one major compaction each.
        state["gc_grace"] = c.table_option("resources", "gc_grace_seconds")
        cql_ok(1, "ALTER TABLE resources WITH gc_grace_seconds = 0;\n", "gc_grace_seconds 0")
        state["altered"] = True
        for n in (1, 2):
            c.nodetool(n, "flush", "helios", "resources")
            rc, out = c.nodetool(n, "compact", "helios", "resources", timeout=600)
            r.log(f"compact on node {n}: exit {rc}")
        r.event("purged on nodes 1 and 2", gc_grace_was=state["gc_grace"])

        # Node 3 back, without repair.
        r.event("start", node=3)
        if not c.start_and_wait(3):
            raise ftlib.NotReady("node 3 did not come back UN")
        cql_ok(1, f"ALTER TABLE resources WITH gc_grace_seconds = {state['gc_grace']};\n", "gc_grace_seconds restored")
        state["altered"] = False
        c.schema_agreement()
        own = local_view(3, ten, rid, "real")
        own_ctl = local_view(3, ctl, ctl_id, "control")
        r.measure("node3_own_copy", {"real": own, "control": own_ctl})
        r.check("node 3 missed the revive: its own copy is still the delete (version 2, deleted_at > 0)",
                bool(own) and own.get("version_id") == 2 and (own.get("deleted_at") or 0) > 0,
                f"node 3 at ONE: {own}")

        # Node 2 down, so every quorum includes node 3.
        r.event("stop", node=2)
        c.docker("stop", 2)
        r.log(f"node 1 sees node 2 DN after {c.wait_state(2, 'DN', from_n=1, timeout=120)} s")
        reads = [h.get(ten, rid, phase="nodes 1 and 3") for _ in range(10)]
        summary = [(x.status, x.version, ftlib.Hfs.ident(x.json) if x.status == 200 else None) for x in reads]
        r.check("read returns the live revived resource, 10 of 10, from nodes 1 and 3",
                all(s == (200, 3, "row9-v3") for s in summary), f"{ftlib.histogram(summary)}")
        ctl_q = c.select_json(1, f"SELECT JSON version_id, toUnixTimestamp(deleted_at) AS deleted_at FROM resources "
                                 f"WHERE {where(ctl, ctl_id)};", consistency="QUORUM")
        r.measure("control_at_quorum_nodes_1_and_3", ctl_q)
        r.check("control: the deleted_at = null revive reads back as deleted at QUORUM (G39's failure reproduced)",
                bool(ctl_q) and ctl_q[0].get("deleted_at") not in (None, 0), f"{ctl_q}")
        up = h.put(ten, rid, "row9-v4", if_match=3, phase="nodes 1 and 3")
        r.check("the next update (If-Match 3) applies: 200, version 4", up.status == 200 and up.version == 4,
                f"{up.status}, version {up.version}")
        vr = {v: h.vread(ten, rid, v, phase="nodes 1 and 3").status for v in (1, 2, 3, 4)}
        r.check("vread: v1 200, v2 410 (the delete marker), v3 200, v4 200", vr == {1: 200, 2: 410, 3: 200, 4: 200}, f"{vr}")

        r.event("start", node=2)
        if not c.start_and_wait(2):
            raise ftlib.NotReady("node 2 did not come back UN")
        ok, took = c.repair(3)
        r.check("nodetool repair on node 3 after the test", ok, f"{took} s")
        at_all = c.resources_at_all(ten, "Patient", [rid])
        r.check("resources at ALL: version 4, deleted_at 0", at_all.get(rid, {}).get("version_id") == 4
                and at_all.get(rid, {}).get("deleted_at") == 0, f"{at_all}")
        ftlib.check_index_final(r, h, c, ten, {rid: "row9-v4"}, old_values={rid: ["row9-v1", "row9-v3"]})

    rc = ftlib.main_guard(r, body)
    if state["altered"] and state["gc_grace"] is not None:
        # The row ended before restoring it: put it back whatever happened.
        c.heal_all()
        c.cql(1, f"ALTER TABLE resources WITH gc_grace_seconds = {state['gc_grace']};\n")
    return rc


if __name__ == "__main__":
    sys.exit(main())
