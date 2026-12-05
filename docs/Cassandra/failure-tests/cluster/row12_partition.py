#!/usr/bin/env python3
"""Row 12, "Partition, RF 3" (roadmap section 6), and section 7's sub-quorum count trigger.

Part A, the partition. hfs and node 1 on one side, nodes 2 and 3 on the
other: nodes 2 and 3 are taken off the cluster network (docker network
disconnect), so node 1 cannot reach them and neither can hfs, whose requests
all end at node 1. Section 6's fault point, "coordinator isolated from the
other two", seen from the side the client is on. (Nodes 2 and 3 also lose
each other; nothing writes on their side, so that changes nothing observed.)
docker/cassandra/README.md's "Coordinator isolated" isolates node 1 itself,
which would leave hfs with nodes 2 and 3, a quorum.

Expected: "Writes fail rather than silently: WriteTimeout until the failure
detector convicts the peers (about 20 s for a plain write at 2 s each, about
18 s for an LWT at 1 s each), and a write that timed out may have applied;
then Unavailable (503); heal; reconciliation verified (ADR-aacruzgon-0072)."
Through hfs, WriteTimeout is 504 and Unavailable 503 (errors.rs). Checked:
no write sent once nodes 2 and 3 are isolated answers 2xx; each answers 503
or 504; among the writes answered after isolation, whenever sent (those in
flight when the partition began are the ones that time out), a 504 comes
before the first 503; after the heal (network connect --ip) and a
repair, every resource's history has no gap, its content is one its writers
sent, no acknowledged write is lost, resources at ALL equal REST, and, after
the sweeper's wait, search and count are right.

No intent row may be left for the tenant, with one exception, the known gap
of ADR-aacruzgon-0119 (issue #194): a write whose intent INSERT (I1) timed out
at the partition's start answers 504 and never sends its compare-and-swap,
but its intent can land on node 1 alone; after the heal the running sweeper's
one quorum read of that time slice can miss it, and only an hfs restart's
startup scan (or the 24 h TTL) clears it. Such an intent is recorded on its
own INFO line, not failed, only when its write never applied, its own request
(the one write of that resource in flight at its stamp) answered 504, and
hfs's log shows that request ended on an I1 timeout with no unknown CAS
outcome for the resource (ftlib.classify_leftover_intents). An intent whose
I1 was acknowledged is on a quorum, and any other leftover fails the row.

Part B, section 7's trigger "count off from the live resource count after a
sub-quorum write". No fault outside the process can land between hfs's
compare-and-swap and its index batch (that needs a seam in the backend,
frozen), so the sub-quorum write is made in raw CQL, in the state a create's
index batch leaves when it reaches only its coordinator: a resource created
through hfs has its resources_by_type row removed at ALL (a tombstone on
every replica), then written again at ONE through node 1 while nodes 2 and 3
are stopped and node 1 sees them down, so node 1 sends them nothing; hinted
handoff is off on node 1, so no hint for them is kept either (nodetool
truncatehints would not lose a hint just written: ftlib "Hints"). Nodes 2
and 3 are then started again. Pausing them instead does not hold: a paused
node still receives the mutation into its socket and can apply it on
unpause rather than drop it as expired. With a 3 s hold that left the row on
a second node in 2 of 12 paused setups (N4), the copy carrying the INSERT's
own timestamp; with a 10 s hold, in 0 of 12, for a reason not shown (README,
"Why the sub-quorum write is not made with paused nodes"). The setup is shown, not assumed: TotalHints on
node 1 stays put through the write; right before the count reads, each
node's own read of the row, from the query trace (ftlib.own_live), shows it
on node 1 only; and node 1's log shows no hint file opened after handoff
went off delivered to node 2 or 3. A setup that does not hold is redone, up
to SETUP_ATTEMPTS times, each attempt recorded; the checks are on the last
one, so a failed setup never passes. Handoff goes back on after the reads. count through hfs is then
read 40 times. Run with the
table's read_repair as it is (BLOCKING), then with read_repair = 'NONE', the
re-run section 7 asks for, and the setting restored.

The 'NONE' re-run needs hfs's count statement prepared again after the
ALTER. A prepared statement keeps the table metadata it was prepared with,
read_repair included (SelectStatement.table; ReadRepair.create reads
command.metadata().params.readRepair), and an ALTER that changes only
read_repair does not invalidate it (QueryProcessor.onAlterTable invalidates
only when TableMetadata.changeAffectsPreparedStatements: columns, indexes,
default TTL or gc_grace). Restarting hfs is not enough: its PREPARE is
answered from the node's cache, stale metadata and all
(QueryProcessor.prepare returns the cached statement; Cassandra 5.0.9). So
gc_grace_seconds is raised by one second right after read_repair = 'NONE',
which invalidates the table's prepared statements on every node; hfs's
driver re-prepares on the Unprepared answer, now with 'NONE'. Before this,
hfs's count still did blocking read repair under 'NONE'
(validate-o1, ADR-aacruzgon-0119). The re-run then checks that the count
reads repaired nothing: nodes 2 and 3 still lack the row after them.
 A measurement for the
report: section 7 says "how long and how often counts as too much is set when
row 8.3 measures it". After a repair, count must equal the live count.
"""

import argparse
import sys
import threading
import time

import ftlib

SETUP_ATTEMPTS = 3  # the sub-quorum setup is redone, each attempt recorded, until it holds

EXPECTED = ("Coordinator isolated from the other two: writes fail rather than silently: WriteTimeout until the failure "
            "detector convicts the peers (about 20 s for a plain write, about 18 s for an LWT), and a write that timed "
            "out may have applied; then Unavailable (503); heal; reconciliation verified. Section 7: count off from the "
            "live resource count after a sub-quorum write, confirmed by re-running with read_repair = 'NONE'")


def partition_writes(recs, t_iso, t_heal):
    """(sent, answered): the writes sent once nodes 2 and 3 were isolated and
    before the heal, judged by their own answers whenever those came; and the
    writes answered after isolation, whenever sent, before the heal. A write
    in flight when the partition began is in the second only: it is the one
    that shows section 6's WriteTimeout, but it may also answer 200, having
    reached a quorum before the disconnects."""
    writes = [x for x in recs if x.get("op") == "update"]
    sent = [x for x in writes if t_iso <= x["t0"] < t_heal]
    answered = [x for x in writes if x["t1"] >= t_iso and x["t0"] < t_heal]
    return sent, answered


def first_answers(answered, t_iso):
    """Seconds from isolation to the first 504, the first 503 and the last 504."""
    s504 = [x["t1"] - t_iso for x in answered if x["status"] == 504]
    s503 = [x["t1"] - t_iso for x in answered if x["status"] == 503]
    return {"first_504": min(s504, default=None), "first_503": min(s503, default=None),
            "last_504": max(s504, default=None)}


def judge_partition_writes(recs, t_iso, t_heal):
    """Row 12's three checks on the partition's writes, as (name, ok, detail):
    a module function so that a run's requests.jsonl can be judged again."""
    sent, answered = partition_writes(recs, t_iso, t_heal)
    silent = [x for x in sent if 200 <= x["status"] < 300]
    other = [x for x in sent if x["status"] not in (503, 504)]
    f = first_answers(answered, t_iso)
    return [
        ("no write sent during the partition answered success (writes fail rather than silently)",
         bool(sent) and not silent, f"{len(sent)} writes; {len(silent)} answered 2xx: {silent[:3]}"),
        ("every write during the partition answered 503 or 504", bool(sent) and not other,
         f"others: {ftlib.histogram(x['status'] for x in other)}"),
        # Over the writes answered after isolation, whenever sent: the writes
        # in flight at the partition's start are the ones that time out.
        ("504 (WriteTimeout) first, then 503 (Unavailable) once the peers are convicted",
         f["first_504"] is not None and f["first_503"] is not None and f["first_504"] < f["first_503"],
         (f"over {len(answered)} writes answered after isolation: first 504 at {f['first_504']} s, first 503 at "
          f"{f['first_503']} s, last 504 at {f['last_504']} s (section 6: about 18 to 20 s)")),
    ]


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--resources", type=int, default=12)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--before", type=float, default=10)
    ap.add_argument("--partition", type=float, default=45, help="seconds nodes 2 and 3 stay off the network")
    ap.add_argument("--after", type=float, default=15)
    ap.add_argument("--count-reads", type=int, default=40)
    ap.add_argument("--skip-trigger", action="store_true", help="part A only")
    ap.add_argument("--skip-partition", action="store_true", help="part B (section 7's trigger) only")
    a = ap.parse_args()

    r = ftlib.Report("row 12", "Partition, RF 3, and the sub-quorum count trigger", a.out, EXPECTED)
    c, h = ftlib.Cluster(r), ftlib.Hfs(r)
    ten = ftlib.tenant("row12")
    restore = {}

    def part_a():
        ids, created = [], {}
        for k in range(a.resources):
            rid = f"ft12-{k}"
            resp = h.put(ten, rid, f"{rid}-g1", phase="setup")
            if resp.status != 201 or not resp.version:
                raise ftlib.NotReady(f"create {rid} answered {resp.status}, version {resp.version}")
            ids.append(rid)
            created[rid] = resp.version
        load = ftlib.UpdateLoad(r, h, ten, ids, writers=a.writers, searchers=1, pause_s=0.2)
        # The setup create is an acknowledged write too: reconciliation checks it.
        load.acked = {rid: [(1, v)] for rid, v in created.items()}
        load.version = dict(created)
        stop_reads = threading.Event()

        def reader():
            rng = ftlib.rnd(99)
            while not stop_reads.is_set():
                h.get(ten, rng.choice(ids), reader=True)
                time.sleep(0.2)

        rt = threading.Thread(target=reader, daemon=True)
        r.event("load started")
        # Whatever ends the partition, the load and the reader stop before the
        # row goes on, and so before its report closes (as row 11 does). A
        # stop that fails after an error is logged, not raised over it.
        ended = False
        try:
            load.start()
            rt.start()
            time.sleep(a.before)
            r.event("partition: nodes 2 and 3 off the network")
            ok = c.disconnect(2) and c.disconnect(3)
            if not ok:
                raise RuntimeError("docker network disconnect failed")
            # The partition's writes are those sent from here, once both
            # disconnects have succeeded, until the heal starts; each is judged by
            # its own answer, even one that comes after the heal began.
            t_iso = r.event("isolated: both disconnects done")
            time.sleep(a.partition)
            t_heal = r.event("heal: nodes 2 and 3 back at their addresses")
            c.connect(2)
            c.connect(3)
            un = c.wait_all_un(views=ftlib.NODES, timeout=180)
            t_un = r.event("three UN from every node", after_s=un)
            time.sleep(a.after)
            ended = True
        finally:
            stop_reads.set()
            try:
                load.stop()
                ftlib.stop_threads([t for t in (rt,) if t.ident is not None], timeout=60)
            except Exception as e:  # see above: raised again on the normal path
                if ended:
                    raise
                r.log(f"stopping the load after the row's error: {type(e).__name__}: {e}")
        t_stop = r.event("load stopped")
        ok, took = c.repair(1)
        r.check("nodetool repair after the heal", ok, f"{took} s")

        recs = r.requests_snapshot()
        during = [x for x in recs if t_iso <= x["t0"] < t_heal]
        r.measure("reads_and_searches_during_partition",
                  ftlib.histogram(x["status"] for x in during if x.get("op") in ("read", "search")))
        for name, ok, detail in judge_partition_writes(recs, t_iso, t_heal):
            r.check(name, ok, detail)
        sent, answered = partition_writes(recs, t_iso, t_heal)
        r.measure("writes_during_partition", ftlib.histogram(x["status"] for x in sent))
        r.measure("writes_answered_after_isolation", ftlib.histogram(x["status"] for x in answered))
        r.measure("seconds_from_partition", first_answers(answered, t_iso))
        after = [x for x in recs if x.get("op") == "update" and x["t0"] >= t_un + 5 and x["t1"] <= t_stop]
        r.check("writes succeed again after the heal", bool(after) and all(x["status"] == 200 for x in after),
                f"{ftlib.histogram(x['status'] for x in after)}")

        # Reconciliation. One sweeper wait for every vread of it together.
        deadline = ftlib.SettleDeadline()
        problems, applied_unknown = [], 0
        current = {}
        for rid in ids:
            g = h.get(ten, rid, phase="reconcile")
            current[rid] = (g.version, ftlib.Hfs.ident(g.json))
            sent = {f"{rid}-g{n}" for n in range(1, load.gen[rid] + 1)}
            acked = {f"{rid}-g{gn}": v for (gn, v) in load.acked[rid]}
            unknown = {f"{rid}-g{gn}" for gn in load.unknown[rid]}
            seen = {}
            for v in range(1, (g.version or 0) + 1):  # v1 is the setup create, <id>-g1
                vr, _ = h.vread_settled(ten, rid, v, deadline, phase="reconcile")
                if vr.status != 200:
                    problems.append(f"{rid} v{v}: vread {vr.status}")
                    continue
                val = ftlib.Hfs.ident(vr.json)
                seen[val] = v
                if val not in sent:
                    problems.append(f"{rid} v{v} holds {val!r}, never sent")
                if val in unknown:
                    applied_unknown += 1
            for val, v in acked.items():
                if seen.get(val) != v:
                    problems.append(f"{rid}: acknowledged {val!r} at v{v} is not there ({seen.get(val)})")
        r.measure("writes_with_unknown_outcome_that_applied", applied_unknown)
        r.check("reconciliation: no history gap, every version holds a sent value, no acknowledged write lost",
                not problems, "; ".join(problems[:6]))
        at_all = c.resources_at_all(ten, "Patient", ids)
        diff = {rid: (current[rid][0], (at_all.get(rid) or {}).get("version_id")) for rid in ids
                if current[rid][0] != (at_all.get(rid) or {}).get("version_id")}
        r.check("resources at ALL equal REST after the heal and repair", not diff, f"{diff}")
        r.check("no search returned a resource whose identifier is not the value searched for", not load.stale,
                f"{load.searches} searches; stale: {load.stale[:5]}")
        live = {rid: cur[1] for rid, cur in current.items()}
        ftlib.check_index_final(r, h, c, ten, live, old_values=load.old_values(live, sample=3), known_gap=True)

    def setup_once(label, k, tc, x, row, key, held_q):
        """One attempt at the sub-quorum row: tombstone at ALL, then nodes 2
        and 3 stopped, and the row written at ONE through node 1 once node 1
        sees them down, so it sends them nothing (handoff is off: no hint
        either); then nodes 2 and 3 started again. Not paused: a paused node
        still receives the mutation into its socket and can apply it on
        unpause instead of dropping it as expired (N4: 2 of 12 paused setups
        with a 3 s hold, the held copy carrying the INSERT's own timestamp)."""
        ts = row["w"] + 1 + 2 * k  # each attempt above the last
        rc, out = c.cql(1, f"CONSISTENCY ALL;\nDELETE FROM resources_by_type USING TIMESTAMP {ts} WHERE {key};\n")
        r.log(f"[{label}] attempt {k + 1}: tombstone at ALL: exit {rc} {out.strip()[-120:]}")
        if rc != 0 or "Error" in out:
            raise RuntimeError(f"[{label}] the tombstone at ALL failed: {out.strip()[-300:]}")
        h0 = c.total_hints(1)
        try:
            for n in (2, 3):
                c.docker("stop", n)
            down = {n: c.wait_state(n, "DN", from_n=1, timeout=120) for n in (2, 3)}
            if None in down.values():
                raise ftlib.NotReady(f"node 1 does not see nodes 2 and 3 down: {down}")
            rc, out = c.cql(1, "CONSISTENCY ONE;\nINSERT INTO resources_by_type (tenant_id, resource_type, "
                               f"last_updated, id, version_id, fhir_version) VALUES ('{tc}', 'Patient', {row['lu']}, "
                               f"'{x}', {row['version_id']}, '{row['fhir_version']}') USING TIMESTAMP {ts + 1};\n")
            answer = " ".join(ln for ln in out.splitlines() if "Error" in ln or "Timeout" in ln)[:300] or "success"
            if rc != 0 or "Error" in out:
                raise RuntimeError(f"[{label}] the write at ONE failed: {out.strip()[-300:]}")
        finally:
            for n in (2, 3):
                c.docker("start", n)
            for n in (2, 3):
                c.wait_healthy(n)
            c.wait_all_un(views=ftlib.NODES, timeout=300)
        h1 = c.total_hints(1)
        held, how = {}, {}
        for n in ftlib.NODES:
            held[n], how[n] = c.own_live(n, held_q,
                                         save_to=f"{a.out}/{label}-attempt{k + 1}-node{n}-own-copy-before.txt")
        hints_unchanged = None not in (h0, h1) and h0 == h1
        return {"attempt": k + 1, "write_answer": answer, "seconds_to_down": down, "node_holds_row": held,
                "how": how, "total_hints_node1": [h0, h1], "hints_unchanged": hints_unchanged,
                "valid": hints_unchanged and held == {1: True, 2: False, 3: False}}

    def subquorum_case(label):
        tc = ftlib.tenant(f"row12-count-{label}")
        live = 0
        for k in range(20):
            resp, _ = h.create(tc, f"c{k}", phase=f"count {label}")
            live += resp.status == 201
        resp, x = h.create(tc, "the sub-quorum one", phase=f"count {label}")
        live += resp.status == 201
        rows = [row for row in c.select_json(1, "SELECT JSON id, toUnixTimestamp(last_updated) AS lu, version_id, "
                                                f"fhir_version, WRITETIME(version_id) AS w FROM resources_by_type "
                                                f"WHERE tenant_id = '{tc}' AND resource_type = 'Patient';",
                                             consistency="ALL") if row["id"] == x]
        if len(rows) != 1:
            raise RuntimeError(f"resources_by_type holds {len(rows)} rows for {x}")
        row = rows[0]
        key = f"tenant_id = '{tc}' AND resource_type = 'Patient' AND last_updated = {row['lu']} AND id = '{x}'"
        held_q = f"SELECT JSON id FROM resources_by_type WHERE {key};"
        mark = c.log_mark(1)
        t_off = int(time.time() * 1000)
        restore["handoff_off"] = True
        if not c.handoff(1, False):
            raise ftlib.NotReady("nodetool disablehandoff did not take on node 1")
        try:
            attempts = []
            for k in range(SETUP_ATTEMPTS):
                # Each attempt goes into the result as it ends, a raise
                # included, so a later attempt's crash keeps the earlier ones.
                try:
                    att = setup_once(label, k, tc, x, row, key, held_q)
                except BaseException as e:
                    attempts.append({"attempt": k + 1, "raised": f"{type(e).__name__}: {e}"[:300]})
                    raise
                else:
                    attempts.append(att)
                finally:
                    r.measure(f"subquorum_{label}", {"attempts": attempts})
                if att["valid"]:
                    break
            att = attempts[-1]
            r.check(f"[{label}] setup: no hint written for the sub-quorum write (handoff off on node 1; "
                    f"TotalHints unchanged)", att["hints_unchanged"],
                    f"TotalHints {att['total_hints_node1']}; attempt {len(attempts)} of {SETUP_ATTEMPTS}")
            r.check(f"[{label}] setup: the row is on node 1 only, right before the count reads (each node's own "
                    f"read, traced)", att["valid"],
                    f"own copies {att['node_holds_row']}; how {att['how']}; the write answered: {att['write_answer']}; "
                    f"attempt {len(attempts)} of {SETUP_ATTEMPTS}"
                    + (f"; earlier attempts' copies {[p['node_holds_row'] for p in attempts[:-1]]}"
                       if len(attempts) > 1 else ""))
            counts = []
            t0 = ftlib.now()
            for _ in range(a.count_reads):
                resp, total = h.count(tc, phase=f"count {label}")
                counts.append(total if resp.status == 200 else f"http {resp.status}")
                time.sleep(0.5)
            # A read that failed is not a count: reported apart from those off.
            failed = [k for k, v in enumerate(counts) if isinstance(v, str)]
            off = [k for k, v in enumerate(counts) if not isinstance(v, str) and v != live]
            after_views, after_local = {}, {}
            for n in ftlib.NODES:
                after_views[n], after_local[n] = c.own_live(n, held_q,
                                                            save_to=f"{a.out}/{label}-node{n}-own-copy-after.txt")
            # A log that could not be read is no proof that nothing was delivered.
            reached = c.hint_deliveries(1, mark, include_partial=True)
            late = [(ts, ip) for (ts, ip, _) in reached or [] if ip in (c.ip(2), c.ip(3)) and ts >= t_off]
            r.check(f"[{label}] setup: no hint file opened after handoff went off was delivered to nodes 2 and 3 "
                    f"(node 1's log)", reached is not None and not late,
                    f"handoff off at {t_off} ms; late deliveries {late}" if reached is not None
                    else "node 1's system.log could not be read")
            if label == "read-repair-none":
                r.check(f"[{label}] the count reads did no read repair: nodes 2 and 3 still lack the row after them "
                        f"(each node's own copy, traced)",
                        after_views == {1: True, 2: False, 3: False},
                        f"own copies after the reads {after_views}; how {after_local}")
        finally:
            # Pending until confirmed: the cleanup tries again, and reports it.
            if c.handoff(1, True):
                restore["handoff_off"] = False
            else:
                r.log("nodetool enablehandoff on node 1 not confirmed; the cleanup tries again")
        r.measure(f"count_after_subquorum_{label}", {
            "live": live, "reads": len(counts), "off": len(off), "failed": len(failed), "values": ftlib.histogram(counts),
            "last_off_read": (off[-1] if off else None), "seconds_of_reads": round(ftlib.now() - t0, 1),
            "node_holds_row_after_reads": after_views, "own_read_how": after_local})
        r.check(f"[{label}] every count read answered 200 (all three nodes up)", not failed,
                f"{len(failed)} of {len(counts)} failed; values {ftlib.histogram(counts)}")
        r.check(f"[{label}] count off from the live count after the sub-quorum write (section 7's signal)",
                not off, f"{len(off)} of {len(counts) - len(failed)} answered reads off (live {live}); "
                         f"{len(failed)} failed; values {ftlib.histogram(counts)}; "
                         f"replicas holding the row afterwards {after_views}", level="info")
        return label, tc, live

    def reprepare():
        """Makes every node drop its prepared statements on resources_by_type,
        so hfs's count is prepared again with read_repair = 'NONE' (docstring)."""
        gc = c.table_option("resources_by_type", "gc_grace_seconds")
        if gc is None:
            raise RuntimeError("gc_grace_seconds of resources_by_type not read")
        restore["gc_grace"] = gc
        applied, rc = c.alter_table("resources_by_type", "gc_grace_seconds", gc + 1)
        if not applied:
            raise RuntimeError(f"gc_grace_seconds {gc + 1} not applied (cqlsh exit {rc})")
        r.log(f"prepared statements on resources_by_type invalidated: gc_grace_seconds {gc} -> {gc + 1}")

    def restore_tables():
        """read_repair first, then gc_grace_seconds: the gc_grace_seconds
        ALTER is what drops the prepared statements, so it comes last, and
        hfs re-prepares with read_repair already restored."""
        applied, rc = c.alter_table("resources_by_type", "read_repair", restore["read_repair"])
        if not applied:
            raise RuntimeError(f"read_repair not restored (cqlsh exit {rc})")
        restore["altered"] = False
        if "gc_grace" in restore:
            applied, rc = c.alter_table("resources_by_type", "gc_grace_seconds", restore["gc_grace"])
            if not applied:
                raise RuntimeError(f"gc_grace_seconds not restored (cqlsh exit {rc})")
            restore.pop("gc_grace")

    def part_b():
        restore["read_repair"] = c.table_option("resources_by_type", "read_repair") or "BLOCKING"
        cases = [subquorum_case("blocking")]
        restore["altered"] = True
        applied, rc = c.alter_table("resources_by_type", "read_repair", "NONE")
        if not applied:
            raise RuntimeError(f"read_repair 'NONE' not applied (cqlsh exit {rc})")
        reprepare()
        c.schema_agreement()
        cases.append(subquorum_case("read-repair-none"))
        restore_tables()
        c.schema_agreement()
        ok, took = c.repair(1)
        r.check("repair after the count cases", ok, f"{took} s")
        for label, tc, live in cases:
            counts = [h.count(tc, phase="count final")[1] for _ in range(5)]
            r.check(f"[{label}] after repair, count equals the live count", all(v == live for v in counts),
                    f"tenant {tc}, live {live}, counts {counts}")

    def body():
        ftlib.preflight(r, c, h)
        if not a.skip_partition:
            try:
                part_a()
            finally:
                c.heal_all()
        if not a.skip_trigger:
            try:
                part_b()
            finally:
                c.heal_all()
                restore_left()

    def restore_left():
        """Puts back what part B left changed, each setting pending until its
        restore is confirmed, in restore_tables' order: gc_grace_seconds only
        once read_repair is back, since that ALTER makes hfs prepare its count
        again and it must not do so with read_repair still 'NONE'. Anything
        not restored fails the row."""
        if restore.get("handoff_off") and c.handoff(1, True):
            restore["handoff_off"] = False
        if restore.get("altered"):
            applied, _ = c.alter_table("resources_by_type", "read_repair", restore["read_repair"])
            if applied:
                restore["altered"] = False
        if "gc_grace" in restore and not restore.get("altered"):
            applied, _ = c.alter_table("resources_by_type", "gc_grace_seconds", restore["gc_grace"])
            if applied:
                restore.pop("gc_grace")
        left = ((["hinted handoff on node 1"] if restore.get("handoff_off") else [])
                + ([f"read_repair of resources_by_type (was {restore['read_repair']})"] if restore.get("altered") else [])
                + ([f"gc_grace_seconds of resources_by_type (was {restore['gc_grace']})"] if "gc_grace" in restore
                   else []))
        if left:
            r.check("the row put back what it changed (hinted handoff, read_repair, gc_grace_seconds)", False,
                    f"not restored: {left}; restore them by hand (README, \"Use test clusters only\")")

    return ftlib.main_guard(r, body)


if __name__ == "__main__":
    sys.exit(main())
