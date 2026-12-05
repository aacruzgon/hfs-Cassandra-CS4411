#!/usr/bin/env python3
"""Row 9, "Revive missed by one replica (G39)" (roadmap section 6), on the cluster.

Fault: node 3 stopped during a revive, and no hint of the revive kept for it
(hinted handoff off on nodes 1 and 2 for the revive: nodetool truncatehints
does not lose a hint just written, ftlib "Hints"); any tombstone the revive
left purged on nodes 1 and 2 (gc_grace_seconds 0 on resources for the
compaction, then restored); node 3 started again without repair.

Expected: "read returns the live resource and its next update applies; no
resources tombstone exists to purge" (walkthrough G39: the revive writes
deleted_at = 0, a newer cell, never a tombstone).

The fault is checked, not assumed. A probe written with handoff still on
shows that the harness sees a hint (TotalHints on node 1 goes up, and once
node 3 is back node 1's log shows the probe's file delivered). With handoff
off, TotalHints on nodes 1 and 2 stays put through the revive, and no hint
file opened after that point is delivered to node 3. (That delivery check
is blind for node 1: its probe's file stays open while node 3 is down, so a
later hint from node 1 would go into it. TotalHints and node 3's own copy
cover node 1.) Node 3's own copy is
then read on node 3 itself (traced, ftlib.own_copy) before any quorum read
could repair it. Then node 2 is stopped, so every quorum read and the next
update's Paxos round must use nodes 1 and 3, and node 3's stale copy takes
part in every reconciliation.

Control, in the same window: a row of another tenant revived the way
ADR-aacruzgon-0024 first allowed (SET deleted_at = null, a cell tombstone),
written in raw CQL. Its revive must show as a tombstone in node 1's sstable
and, after the purge and node 3's return, read back at QUORUM as deleted: the
resurrection G39 describes, which shows the harness can see the failure.
"""

import argparse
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
    ctl_id, probe_id = "g39-control", "hint-probe"
    state = {"gc_grace": None, "altered": False, "handoff_off": []}

    def where(t, rid):
        return f"tenant_id = '{t}' AND resource_type = 'Patient' AND id = '{rid}'"

    def cql_ok(n, stmt, what):
        rc, out = c.cql(n, stmt)
        ok = rc == 0 and "Error" not in out and "Exception" not in out
        r.log(f"cql on node {n} ({what}): exit {rc} {out.strip()[-200:]}")
        if not ok:
            raise RuntimeError(f"{what} failed: {out[-300:]}")

    def own(n, t, rid, label):
        rows, local = c.own_copy(n, f"SELECT JSON version_id, toUnixTimestamp(deleted_at) AS deleted_at "
                                    f"FROM resources WHERE {where(t, rid)};",
                                 save_to=f"{a.out}/node{n}-own-copy-{label}.txt")
        return (rows[0] if rows else None), local

    def restore():
        """Puts back what the row changed, inside the guarded body, so it runs
        before Report.finish closes the row's files: hinted handoff on each
        node still off, and gc_grace_seconds if it is still 0. A setting stays
        pending until its restore is confirmed, the other is tried anyway, and
        one not restored fails the row."""
        if state["handoff_off"] or state["altered"]:
            c.heal_all()
        for n in list(state["handoff_off"]):
            if c.handoff(n, True):
                state["handoff_off"].remove(n)
        if state["altered"] and state["gc_grace"] is not None:
            applied, _ = c.alter_table("resources", "gc_grace_seconds", state["gc_grace"])
            r.log(f"gc_grace_seconds restored after the row ended early: {applied}")
            if applied:
                state["altered"] = False
        left = ([f"hinted handoff on node {n}" for n in state["handoff_off"]]
                + (["gc_grace_seconds of resources"] if state["altered"] else []))
        if left:
            r.check("the row put back what it changed (hinted handoff, gc_grace_seconds)", False,
                    f"not restored: {left}; restore them by hand (README, \"Use test clusters only\")")

    def body():
        try:
            run_row()
        finally:
            restore()

    def run_row():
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

        # Node 3 down. A probe with handoff on: the harness must see its hint.
        # The fault must have happened, as in row 11: a stop that failed, or a
        # node never seen DN, ends the row as not run.
        r.event("stop", node=3)
        if not c.docker("stop", 3):
            raise ftlib.NotReady("docker stop of node 3 failed: the fault was not made")
        down = c.wait_state(3, "DN", from_n=1, timeout=120)
        r.log(f"node 1 sees node 3 DN after {down} s")
        if down is None:
            raise ftlib.NotReady("node 1 did not see node 3 DN within 120 s")
        marks = {n: c.log_mark(n) for n in (1, 2)}
        h0 = {n: c.total_hints(n) for n in (1, 2)}
        cql_ok(1, f"CONSISTENCY QUORUM;\nINSERT INTO resources (tenant_id, resource_type, id, version_id, deleted_at, "
                  f"last_updated) VALUES ('{ctl}', 'Patient', '{probe_id}', 1, '1970-01-01 00:00:00+0000', "
                  f"'2026-01-01 00:00:00+0000');\n", "hint probe, handoff on")
        # A hint waits in the write buffer until the next flush (hints_flush_period,
        # 10 s), and its file is named for when the flush opened it: wait past one
        # flush, so the probe's file is older than the moment handoff goes off.
        time.sleep(12)
        h1 = {n: c.total_hints(n) for n in (1, 2)}
        r.measure("hint_files_after_probe", {n: c.hint_files(n) for n in (1, 2)})
        r.check("control: a write with node 3 down and handoff on is hinted (TotalHints on node 1 goes up)",
                None not in (h0[1], h1[1]) and h1[1] > h0[1], f"TotalHints before {h0}, after {h1}")

        # Handoff off on both coordinators, then the revive: no hint for node 3.
        t_off = int(time.time() * 1000)
        state["handoff_off"] = [1, 2]
        off_ok = all([c.handoff(n, False) for n in (1, 2)])
        r.event("handoff off", nodes=[1, 2], statushandoff_agrees=off_ok)
        if not off_ok:
            raise ftlib.NotReady("nodetool disablehandoff did not take on nodes 1 and 2")
        h2 = {n: c.total_hints(n) for n in (1, 2)}
        rv = h.put(ten, rid, "row9-v3", phase="revive")
        r.check("the revive through hfs answers 201 with version 3", rv.status == 201 and rv.version == 3,
                f"{rv.status}, version {rv.version}")
        cql_ok(1, f"CONSISTENCY QUORUM;\nUPDATE resources USING TIMESTAMP {t1 + 1000} SET deleted_at = null, version_id = 3 "
                  f"WHERE {where(ctl, ctl_id)};\n", "control row, revived with deleted_at = null")
        time.sleep(3)
        h3 = {n: c.total_hints(n) for n in (1, 2)}
        r.measure("total_hints", {"before_probe": h0, "after_probe": h1, "handoff_off": h2, "after_revive": h3})
        r.measure("hint_files_after_revive", {n: c.hint_files(n) for n in (1, 2)})
        r.check("no hint written for node 3 while handoff was off (TotalHints on nodes 1 and 2 unchanged)",
                None not in list(h2.values()) + list(h3.values()) and h2 == h3, f"handoff off {h2}, after the revive {h3}")

        # Tombstones written by the revive: none for the real row, one for the control.
        tomb = c.deletions_in_sstables(1, "resources", [rid, ctl_id])
        r.measure("deletion_in_node1_sstables", tomb)
        r.check("the revive through hfs left no tombstone in resources (node 1's sstables)", tomb.get(rid) is False,
                f"{rid}: {tomb.get(rid)}")
        r.check("control: the deleted_at = null revive left a tombstone (the harness sees one)", tomb.get(ctl_id) is True,
                f"{ctl_id}: {tomb.get(ctl_id)}")

        # Purge on nodes 1 and 2: gc_grace_seconds 0 for one major compaction each.
        # The restore guard is set before the ALTER, so any exit restores it.
        state["gc_grace"] = c.table_option("resources", "gc_grace_seconds")
        if state["gc_grace"] is None:
            # No value to put back: stop before the ALTER, as row 12 does.
            raise ftlib.NotReady("gc_grace_seconds of resources not read (system_schema.tables gave no row)")
        state["altered"] = True
        applied, rc = c.alter_table("resources", "gc_grace_seconds", 0)
        if not applied:
            raise RuntimeError(f"gc_grace_seconds 0 not applied (cqlsh exit {rc})")
        for n in (1, 2):
            # Both must complete on both nodes: the control below reads at
            # QUORUM with node 2 stopped later, and node 3 missed the revive.
            rc, out = c.nodetool(n, "flush", "helios", "resources")
            if rc != 0:
                raise RuntimeError(f"flush on node {n} exited {rc}: {out.strip()[-200:]}")
            rc, out = c.nodetool(n, "compact", "helios", "resources", timeout=600)
            r.log(f"compact on node {n}: exit {rc}")
            if rc != 0:
                raise RuntimeError(f"major compaction on node {n} exited {rc}: {out.strip()[-200:]}")
        r.event("purged on nodes 1 and 2", gc_grace_was=state["gc_grace"])

        # gc_grace_seconds back before node 3 starts: a hint is dropped as expired
        # while its table's gc_grace_seconds is 0 (Hint.isLive), and the probe's
        # must be delivered.
        applied, rc = c.alter_table("resources", "gc_grace_seconds", state["gc_grace"])
        if not applied:
            raise RuntimeError(f"gc_grace_seconds not restored (cqlsh exit {rc})")
        state["altered"] = False

        # Node 3 back, without repair; handoff on again, so a hint, had one been
        # kept, would now be delivered (the probe's is).
        r.event("start", node=3)
        if not c.start_and_wait(3):
            raise ftlib.NotReady("node 3 did not come back UN")
        c.schema_agreement()
        # Handoff on again; a node whose restore is not confirmed stays pending
        # for restore() to try again and report.
        state["handoff_off"] = [n for n in (1, 2) if not c.handoff(n, True)]
        deliveries, t_wait = {}, ftlib.now()
        while ftlib.now() - t_wait < 90:
            deliveries = {n: c.hint_deliveries(n, marks[n]) for n in (1, 2)}
            if any(ip == c.ip(3) for (_, ip, _) in deliveries[1] or []):
                break
            time.sleep(5)
        time.sleep(15)  # one more dispatch period (10 s) for anything else queued
        deliveries = {n: c.hint_deliveries(n, marks[n]) for n in (1, 2)}
        reached = {n: c.hint_deliveries(n, marks[n], include_partial=True) for n in (1, 2)}
        r.measure("hint_deliveries_since_node3_stopped", deliveries)
        r.check("control: the probe's hint is delivered to node 3 once it is back (node 1's log)",
                any(ip == c.ip(3) and ts < t_off for (ts, ip, _) in deliveries[1] or []),
                f"{deliveries[1]}" if deliveries[1] is not None else "node 1's log could not be read")
        # A log that could not be read is no proof that nothing was delivered.
        unread = [n for n in (1, 2) if reached[n] is None]
        late = [(n, ts, ip) for n in (1, 2) for (ts, ip, _) in reached[n] or [] if ip == c.ip(3) and ts >= t_off]
        r.check("no hint file opened after handoff was turned off was delivered to node 3 (nodes 1 and 2's logs)",
                not unread and not late, f"handoff off at {t_off} ms; late deliveries {late}"
                + (f"; system.log not read on node(s) {unread}" if unread else ""))
        own_probe, local_probe = own(3, ctl, probe_id, "probe")
        r.check("control: node 3's own copy holds the probe (delivered by hint; read on node 3 itself, traced)",
                local_probe and bool(own_probe), f"{own_probe}, served by node 3 itself: {local_probe}")
        own_real, local_real = own(3, ten, rid, "real")
        own_ctl, local_ctl = own(3, ctl, ctl_id, "control")
        r.measure("node3_own_copy", {"real": [own_real, local_real], "control": [own_ctl, local_ctl]})
        r.check("node 3 missed the revive: its own copy (read on node 3 itself, traced) is still the delete "
                "(version 2, deleted_at > 0)",
                local_real and bool(own_real) and own_real.get("version_id") == 2 and (own_real.get("deleted_at") or 0) > 0,
                f"node 3: {own_real}, served by node 3 itself: {local_real}")

        # Node 2 down, so every quorum includes node 3.
        r.event("stop", node=2)
        if not c.docker("stop", 2):
            raise ftlib.NotReady("docker stop of node 2 failed: a quorum need not include node 3")
        down2 = c.wait_state(2, "DN", from_n=1, timeout=120)
        r.log(f"node 1 sees node 2 DN after {down2} s")
        if down2 is None:
            raise ftlib.NotReady("node 1 did not see node 2 DN within 120 s: a quorum need not include node 3")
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

    return ftlib.main_guard(r, body)


if __name__ == "__main__":
    sys.exit(main())
