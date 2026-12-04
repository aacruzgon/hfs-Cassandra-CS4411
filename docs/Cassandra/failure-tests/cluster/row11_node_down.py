#!/usr/bin/env python3
"""Row 11, "Node down, RF 3" (roadmap section 6).

Fault: one of the three nodes stopped (--how stop: docker stop, a clean
shutdown that tells gossip at once) or killed (--how kill: SIGKILL, so the
others mark it down only when the failure detector convicts it, the window
in which section 6 says every multi-partition index batch fails, the write
still answers success and keeps its intent, and the sweeper finishes it:
ADR-sam-michaels-0006 IW15). It stays down well under max_hint_window (3 h),
then is started, and repaired at once (the operations rules).

A mixed load runs through hfs the whole time, each worker on Patients of its
own: create, read, update with If-Match (a compare-and-swap with a
condition: the LWTs), delete, then read (410), search by identifier, and
count.

Expected: "Reads and writes continue at LOCAL_QUORUM; LWTs continue;
restart and repair at once, within 3 h of the stop; no data loss."
Checked: every request answered as it should, in each phase (the first 30 s
after the fault reported apart); a write that answered 504 retires its id and
must have settled, applied or not, after the sweeper's wait; every
acknowledged delete left its marker in the history; after repair, resources at ALL equal what
REST reads, and every acknowledged version reads back by vread; after the
sweeper's wait, no intent left, search finds every live resource by its
current identifier and nothing by an old one, and count equals the live
resources.
"""

import argparse
import sys
import threading
import time

import ftlib

EXPECTED = ("One of three nodes stopped for less than max_hint_window (3 h): reads and writes continue at "
            "LOCAL_QUORUM; LWTs continue; restart and repair at once, within 3 h of the stop; no data loss. While one "
            "node is down or hung, every multi-partition index batch fails until gossip marks it down; the writes still "
            "answer success with their intents kept, and the sweeper finishes them (IW15)")

SETTLE_S = 30


class Worker:
    """One worker's Patients and what it was told about each."""

    def __init__(self, k, r, h, ten, stop_ev, pause_s):
        self.k, self.r, self.h, self.ten, self.stop_ev, self.pause_s = k, r, h, ten, stop_ev, pause_s
        self.rng = ftlib.rnd(k)
        self.live = {}  # id -> (version, value) last acknowledged
        self.gone = {}  # id -> last value, deleted
        self.acked = []  # (id, version, value) of every 2xx write
        self.deleted = []  # (id, last version the worker saw) of every 2xx delete: a delete is a version
        self.bad = []  # requests that did not answer as expected
        # A write that answered 504 may or may not have applied (issue #77,
        # ADR-aacruzgon-0072 decision 4), and it may still apply later: an
        # accepted Paxos proposal is committed by the next round on the
        # partition, the sweeper's LOCAL_SERIAL read of its intent included,
        # and a plain read does not see it before then. So its id is retired:
        # nothing more is written to it, it is settled once the load has
        # stopped and the sweeper has had its time, and the invariants below
        # judge it (read-back, resources at ALL, vread of every acknowledged
        # write, intents, search, count).
        self.unknown = []  # {t, t_abs, op, id, value, before: (version, value) or None, applied}
        self.lwt_ok = 0
        self.n = 0

    def expect(self, resp, want, op, rid=None, value=None):
        if resp.status not in want:
            if resp.status == 504 and rid is not None:
                self.unknown.append({"t": self.r.rel(resp.t0), "t_abs": resp.t1, "op": op, "id": rid, "value": value,
                                     "before": self.live.pop(rid, None), "applied": None})
                return False
            self.bad.append({"t": self.r.rel(resp.t0), "op": op, "status": resp.status, "error": resp.error,
                             "path": resp.path})
            return False
        return True

    def resync(self, rid):
        g = self.h.get(self.ten, rid, worker=self.k, resync=True)
        if g.status == 200:
            self.live[rid] = (g.version, ftlib.Hfs.ident(g.json))
        elif g.status == 410:
            self.gone[rid] = self.live.pop(rid, (None, None))[1]

    def settle(self, u):
        """The state of a retired id once the sweeper has had its time: the
        504'd write applied, or did not; anything else is wrong. Returns why
        not, or None."""
        g = self.h.get(self.ten, u["id"], worker=self.k, phase="settle")
        before, now = u["before"], (g.version, ftlib.Hfs.ident(g.json)) if g.status == 200 else None
        if u["op"] == "create":
            ok_not, ok_yes = g.status == 404, g.status == 200 and now == (1, u["value"])
        elif u["op"] == "delete":
            ok_not, ok_yes = g.status == 200 and now == before, g.status == 410
        else:
            ok_not = g.status == 200 and now == before
            ok_yes = g.status == 200 and now == (before[0] + 1, u["value"])
        if not (ok_not or ok_yes):
            return f"{u['op']} of {u['id']} answered 504; it now reads {g.status} {now}, before it {before}"
        u["applied"] = ok_yes
        if g.status == 200:
            self.live[u["id"]] = now
        elif g.status == 410:
            self.gone[u["id"]] = (before or (None, None))[1]
        return None

    def step(self):
        self.n += 1
        value = f"w{self.k}-n{self.n}"
        op = self.rng.choices(["create", "read", "update", "delete", "search", "count"], [1, 4, 6, 1, 3, 1])[0]
        if op == "create" or len(self.live) < 3:
            # A client-chosen id (PUT, update as create), so a create whose
            # outcome is unknown can be read back by its id.
            rid = f"ft11-w{self.k}-n{self.n}"
            resp = self.h.put(self.ten, rid, value, worker=self.k, create=True)
            if self.expect(resp, (201,), "create", rid, value):
                self.live[rid] = (resp.version, value)
                self.acked.append((rid, resp.version, value))
            elif resp.status != 504:
                self.resync(rid)
            return
        rid = self.rng.choice(sorted(self.live))
        version, cur = self.live[rid]
        if op == "read":
            resp = self.h.get(self.ten, rid, worker=self.k)
            if self.expect(resp, (200,), "read") and ftlib.Hfs.ident(resp.json) != cur:
                self.bad.append({"t": self.r.rel(resp.t0), "op": "read", "status": 200,
                                 "detail": f"{rid} reads {ftlib.Hfs.ident(resp.json)!r}, last write {cur!r}"})
        elif op == "update":
            resp = self.h.put(self.ten, rid, value, if_match=version, worker=self.k)
            if self.expect(resp, (200,), "update If-Match", rid, value):
                self.live[rid] = (resp.version, value)
                self.acked.append((rid, resp.version, value))
                self.lwt_ok += 1
            elif resp.status != 504:
                self.resync(rid)
        elif op == "delete":
            resp = self.h.delete(self.ten, rid, worker=self.k)
            if self.expect(resp, (200, 204), "delete", rid):
                self.deleted.append((rid, version))
                self.gone[rid] = self.live.pop(rid)[1]
                g = self.h.get(self.ten, rid, worker=self.k)
                self.expect(g, (410,), "read after delete")
            elif resp.status != 504:
                self.resync(rid)
        elif op == "search":
            resp, hits = self.h.search_ident(self.ten, cur, worker=self.k)
            if self.expect(resp, (200,), "search"):
                if any(hv != cur for (_, hv, _) in hits):
                    self.bad.append({"t": self.r.rel(resp.t0), "op": "search", "status": 200,
                                     "detail": f"stale hit for {cur!r}: {hits}"})
        else:
            resp, _ = self.h.count(self.ten, worker=self.k)
            self.expect(resp, (200,), "count")

    def loop(self):
        while not self.stop_ev.is_set():
            self.step()
            time.sleep(self.pause_s)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--how", choices=("stop", "kill", "none"), default="kill",
                    help="none: the same load and checks with no fault, the control run")
    ap.add_argument("--node", type=int, default=3)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--before", type=float, default=20, help="seconds of load before the fault")
    ap.add_argument("--outage", type=float, default=120, help="seconds the node stays down")
    ap.add_argument("--after", type=float, default=20, help="seconds of load after it is back")
    ap.add_argument("--pause", type=float, default=0.05, help="each worker's pause between requests")
    a = ap.parse_args()

    what = {"stop": "stopped", "kill": "killed", "none": "left up (control run, no fault)"}[a.how]
    r = ftlib.Report(f"row 11 ({a.how})", f"Node down, RF 3: node {a.node} {what} for {a.outage:.0f} s",
                     a.out, EXPECTED)
    c, h = ftlib.Cluster(r), ftlib.Hfs(r)
    ten = ftlib.tenant(f"row11-{a.how}")
    peer = next((n for n in ftlib.NODES if n != a.node), 1)

    stop_ev = threading.Event()
    threads = []

    def body():
        try:
            run_row()
        finally:
            # Whatever ended the row, its load stops before the report closes.
            stop_ev.set()
            for t in threads:
                t.join(timeout=120)

    def run_row():
        ftlib.preflight(r, c, h)
        workers = [Worker(k, r, h, ten, stop_ev, a.pause) for k in range(a.workers)]
        threads.extend(threading.Thread(target=w.loop, daemon=True) for w in workers)
        r.event("load started", workers=a.workers)
        for t in threads:
            t.start()
        time.sleep(a.before)
        t_fault = r.event(a.how, node=a.node)
        if a.how != "none":
            # The outage is scored only once it is real: the fault command
            # succeeded and the peer reports the node down.
            if not c.docker(a.how, a.node):
                raise ftlib.NotReady(f"docker {a.how} of node {a.node} failed: the fault was not made")
            dn = c.wait_state(a.node, "DN", from_n=peer, timeout=90)
            r.measure("seconds_until_marked_down", dn)
            if dn is None:
                raise ftlib.NotReady(f"node {peer} did not see node {a.node} down within 90 s of the {a.how}")
            r.event("marked DN", node=a.node, after_s=dn)
        time.sleep(max(0, a.outage - (ftlib.now() - r.t0 - t_fault)))
        t_start = r.event("start", node=a.node)
        if a.how != "none" and not c.start_and_wait(a.node):
            raise ftlib.NotReady(f"node {a.node} did not come back UN")
        r.event("three UN", node=a.node)
        ok, took = c.repair(a.node)
        t_repaired = r.event("repaired", node=a.node, seconds=took)
        r.check("repair at once, with all three nodes up (control: no node stopped)" if a.how == "none" else
                "restart and repair at once, within 3 h of the stop", ok and (t_repaired - t_fault) < 3 * 3600,
                f"repair {'ok' if ok else 'failed'} in {took} s; {t_repaired - t_fault:.0f} s after the {a.how}")
        time.sleep(a.after)
        stop_ev.set()
        ftlib.stop_threads(threads)
        r.event("load stopped")

        bounds = [("before", 0), (f"first {SETTLE_S} s after the {a.how}", t_fault),
                  ("node down", t_fault + SETTLE_S), ("restart and repair", t_start), ("after", t_repaired)]
        recs = r.requests_snapshot()
        r.measure("statuses_by_phase", ftlib.statuses_by_phase(recs, bounds))
        bad = sorted((b for w in workers for b in w.bad), key=lambda b: b["t"])
        by_phase = {}
        for b in bad:
            by_phase.setdefault(ftlib.phase_of(b["t"], bounds), []).append(b)
        r.measure("unexpected_answers_by_phase", {p: len(v) for p, v in by_phase.items()})
        settle = by_phase.get(bounds[1][0], [])
        rest = [b for p, v in by_phase.items() if p != bounds[1][0] for b in v]
        r.check(f"every request answered as expected in the control's first {SETTLE_S} s (all nodes up)"
                if a.how == "none" else f"every request answered as expected in the first {SETTLE_S} s after the {a.how}",
                not settle,
                f"{len(settle)} unexpected: {settle[:5]}")
        r.check("every request answered as expected before, during and after the outage", not rest,
                f"{len(rest)} unexpected: {rest[:5]}")
        lwt_down = sum(1 for x in recs if x.get("op") == "update" and x["status"] == 200
                       and t_fault + SETTLE_S <= x["t0"] < t_start)
        r.check("LWTs: If-Match updates answered 200 with all three nodes up (control)" if a.how == "none" else
                "LWTs continue: If-Match updates answered 200 while the node was down", lwt_down > 0,
                f"{lwt_down} after the first {SETTLE_S} s and before the restart")

        # Writes whose outcome was unknown, their ids retired: settled once
        # the sweeper has had its time after the last of them (its grace and
        # poll, FT_SWEEPER_WAIT_S, and a margin).
        unknown = [u for w in workers for u in w.unknown]
        if unknown:
            wait = max(u["t_abs"] for u in unknown) + ftlib.SWEEPER_WAIT_S + 15 - ftlib.now()
            r.log(f"{len(unknown)} writes answered 504; settling them in {max(0, wait):.0f} s")
            time.sleep(max(0, wait))
        unsettled = [why for w in workers for u in w.unknown for why in [w.settle(u)] if why]
        r.measure("writes_with_unknown_outcome", {"answered_504": len(unknown),
                                                  "applied": sum(1 for u in unknown if u["applied"]),
                                                  "by_phase": ftlib.histogram(ftlib.phase_of(u["t"], bounds)
                                                                              for u in unknown)})
        r.check("every write that answered 504 settled, after the sweeper's wait, as applied or not applied",
                not unsettled, f"{len(unknown)} answered 504, their ids then left alone; wrong: {unsettled[:5]}")

        # No data loss.
        live = {rid: v for w in workers for rid, v in w.live.items()}
        gone = {rid: v for w in workers for rid, v in w.gone.items()}
        rest_now = {}
        for rid in list(live) + list(gone):
            g = h.get(ten, rid, phase="final")
            rest_now[rid] = (g.status, g.version)
        wrong = {rid: rest_now[rid] for rid in live if rest_now[rid] != (200, live[rid][0])}
        wrong.update({rid: rest_now[rid] for rid in gone if rest_now[rid][0] != 410})
        r.check("every resource reads back as last acknowledged (live at its version, deleted 410)", not wrong,
                f"{len(live)} live, {len(gone)} deleted; wrong: {dict(list(wrong.items())[:5])}")
        at_all = c.resources_at_all(ten, "Patient", list(live))
        diff = {rid: (live[rid][0], (at_all.get(rid) or {}).get("version_id")) for rid in live
                if (at_all.get(rid) or {}).get("version_id") != live[rid][0]}
        r.check("resources at ALL equal REST for every live resource", not diff, f"{dict(list(diff.items())[:5])}")
        acked = [x for w in workers for x in w.acked]
        lost = []
        for rid, v, value in acked:
            vr = h.vread(ten, rid, v, phase="final")
            if vr.status != 200 or ftlib.Hfs.ident(vr.json) != value:
                lost.append((rid, v, value, vr.status))
        r.check("every acknowledged write reads back by vread with its content", not lost,
                f"{len(acked)} acknowledged; lost: {lost[:5]}")
        # The marker's version comes from the resource's history (the DELETE
        # entry after the last version the worker saw), not from that version + 1.
        deleted = [x for w in workers for x in w.deleted]
        no_marker = []
        for rid, seen in deleted:
            hr, hist = h.history(ten, rid, phase="final")
            marker = min((v for v, m in hist if m == "DELETE" and v > seen), default=None)
            vr = h.vread(ten, rid, marker, phase="final") if marker else None
            if vr is None or vr.status != 410:
                no_marker.append((rid, seen, marker, hr.status, vr.status if vr else None))
        r.check("every acknowledged delete left its marker: a DELETE in its history, and vread of it answers 410",
                not no_marker, f"{len(deleted)} acknowledged deletes; without a marker (id, last seen, marker, "
                               f"history, vread): {no_marker[:5]}")
        olds = {}
        for rid, _v, value in acked:
            if rid in live and value != live[rid][1]:
                olds.setdefault(rid, []).append(value)
        olds = {rid: vals[:1] + vals[-2:] for rid, vals in olds.items()}
        ftlib.check_index_final(r, h, c, ten, {rid: v[1] for rid, v in live.items()},
                                gone=list(gone.values()), old_values=olds)

    return ftlib.main_guard(r, body)


if __name__ == "__main__":
    sys.exit(main())
