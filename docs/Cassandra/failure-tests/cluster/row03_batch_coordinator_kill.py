#!/usr/bin/env python3
"""Row 3, "Batch partially applied" (roadmap section 6), on the three-node cluster.

Fault: the coordinator node killed (docker kill, SIGKILL) while batches are in
flight on it. Expected: "Batchlog replay completes the batch; tag check hides
nothing wrong meanwhile."

Two loads run across the same kill:

1. CQL (batch_client.py, inside another node's container): logged batches of
   two partitions, each with its own id, all sent to the node that is killed,
   64 in flight. After the node is back and the batchlog has had time to
   replay (it replays a batch older than 2 x write_request_timeout, every
   10 s), both partitions are read at ALL, before any repair: every batch must
   have both rows or neither, and every acknowledged batch both. The surviving
   nodes' BatchlogManager TotalBatchesReplayed, before and after, says whether
   a replay ran.
2. hfs (ftlib.UpdateLoad): unconditional updates of 16 Patients by 8 writers,
   whose index batches the driver spreads over the three nodes, and 2
   searchers. No search may return a resource whose identifier is not the one
   searched for, at any time. After the node is back: repair at once (section
   6's operations rules), the sweeper's wait, then the index checks.

No exact count is asserted right after a failed write (section 6's preamble);
count is checked only after repair and the sweeper.

The kill must have hit a CQL batch in flight: one sent before it and answered
after it or never, or one that answered ConnectionShutdown (the driver had it
on the coordinator's connection when that connection closed; batches are not
retried). Without one, the mid-batch fault was not exercised: the row records
every check and ends as not run, never as passed, or as failed when a check
failed.
"""

import argparse
import json
import os
import subprocess
import sys
import time

import ftlib

EXPECTED = ("Coordinator node killed mid-batch on the cluster: batchlog replay completes the batch; "
            "tag check hides nothing wrong meanwhile")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--kill-node", type=int, default=1)
    ap.add_argument("--resources", type=int, default=16)
    ap.add_argument("--writers", type=int, default=8)
    ap.add_argument("--searchers", type=int, default=2)
    ap.add_argument("--kill-after", type=float, default=10, help="seconds of load before the kill")
    ap.add_argument("--down-for", type=float, default=20, help="seconds the node stays down")
    ap.add_argument("--inflight", type=int, default=64)
    ap.add_argument("--max-batches", type=int, default=100000)
    ap.add_argument("--rate", type=float, default=400, help="CQL batches a second, at most")
    ap.add_argument("--replay-wait", type=float, default=30)
    a = ap.parse_args()

    r = ftlib.Report("row 3", "Batch partially applied: coordinator killed mid-batch", a.out, EXPECTED)
    c, h = ftlib.Cluster(r), ftlib.Hfs(r)
    victim = a.kill_node
    client = next(n for n in ftlib.NODES if n != victim)
    survivors = [n for n in ftlib.NODES if n != victim]
    ten, ten_cql = ftlib.tenant("row3"), ftlib.tenant("row3-cql")
    script = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "batch_client.py")).read()

    def body():
        ftlib.preflight(r, c, h)
        ids = []
        for k in range(a.resources):
            resp, rid = h.create(ten, f"seed-{k}", phase="setup")
            if resp.status != 201 or not rid:
                raise ftlib.NotReady(f"create {k} answered {resp.status}")
            ids.append(rid)
        # Make each resource's first value <id>-g1, the value UpdateLoad starts
        # from, and seed its ledger with the version that PUT acknowledged: if
        # no later update gets a 200, that version is the one that must stay.
        setup_version = {}
        for rid in ids:
            resp = h.put(ten, rid, f"{rid}-g1", phase="setup")
            if resp.status != 200 or not resp.version:
                raise ftlib.NotReady(f"setup update of {rid} answered {resp.status}, version {resp.version}")
            setup_version[rid] = resp.version
        load = ftlib.UpdateLoad(r, h, ten, ids, writers=a.writers, searchers=a.searchers)
        load.version = dict(setup_version)
        load.acked = {rid: [(1, v)] for rid, v in setup_version.items()}
        replayed_before = {n: c.batches_replayed(n) for n in survivors}

        stream_s = a.kill_after + a.down_for + 15
        log_path = os.path.join(a.out, "batch-stream.log")
        with open(log_path, "w") as log:
            proc = subprocess.Popen(
                ["docker", "exec", "-i", c.node(client), "python3", "-", "stream", c.ip(victim), ten_cql,
                 str(stream_s), str(a.inflight), str(a.max_batches), str(a.rate)],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, text=True)
            proc.stdin.write(script)
            proc.stdin.close()
            stream_rc = None
            # Armed as soon as the stream runs: hfs's load starting is inside it.
            try:
                r.event("load started", hfs_writers=a.writers, cql_inflight=a.inflight, cql_coordinator=victim)
                load.start()
                time.sleep(a.kill_after)
                t_kill = r.event("kill", node=victim)
                # The fault must have happened: a kill that failed leaves the
                # coordinator up, and the restart below would then see it UN.
                if not c.docker("kill", victim) or c.running(victim):
                    raise ftlib.NotReady(f"docker kill did not stop node {victim}: the fault was not made")
                time.sleep(a.down_for)
                r.event("start", node=victim)
                up = c.start_and_wait(victim)
                t_up = r.event("three UN" if up else "node did not come back", node=victim)
                if not up:
                    raise ftlib.NotReady(f"node {victim} did not come back UN")
            finally:
                # Whatever ended the fault: hfs's load stops (the threads that
                # started) and the CQL stream is reaped before the row goes on
                # or ends, each whatever the other did; a cleanup error is
                # logged and does not hide the row's own reason.
                try:
                    load.stop()
                    r.event("hfs load stopped", searches=load.searches)
                except Exception as e:  # noqa: BLE001 - see above
                    r.log(f"stopping hfs's load after the fault: {type(e).__name__}: {e}")
                try:
                    try:
                        stream_rc = proc.wait(timeout=120)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        stream_rc = proc.wait(timeout=30)
                        r.log("the CQL stream did not end in 120 s; killed")
                except Exception as e:  # noqa: BLE001 - see above
                    r.log(f"reaping the CQL stream after the fault: {type(e).__name__}: {e}")
        if any(t.is_alive() for t in load.threads):
            raise RuntimeError("hfs's load threads were still running after the stop (see the timeline)")
        r.log(f"waiting {a.replay_wait} s for the batchlog replay")
        time.sleep(a.replay_wait)
        replayed_after = {n: c.batches_replayed(n) for n in survivors}

        # 1. The CQL batches, read at ALL before any repair.
        sent, acked, errors, sent_at, answered_at, done = set(), set(), {}, {}, {}, None
        with open(log_path) as f:
            for line in f:
                p = line.split()
                if p and p[0] == "SENT":
                    sent.add(f"b{p[1]}")
                    sent_at[f"b{p[1]}"] = float(p[2])
                elif p and p[0] == "ACK":
                    acked.add(f"b{p[1]}")
                    answered_at[f"b{p[1]}"] = float(p[2])
                elif p and p[0] == "ERR":
                    errors[f"b{p[1]}"] = " ".join(p[3:5])
                    answered_at[f"b{p[1]}"] = float(p[2])
                elif p and p[0] == "DONE":
                    done = line.strip()
        # Without a stream that ran, the read at ALL finds no batch and both
        # batch checks below would pass with nothing tested.
        r.check("the CQL batch stream ran: it exited 0, finished, and sent batches before the kill",
                stream_rc == 0 and done is not None and any(t < r.t0 + t_kill for t in sent_at.values()),
                f"exit {stream_rc}; {len(sent)} sent, {sum(1 for t in sent_at.values() if t < r.t0 + t_kill)} "
                f"before the kill; {done or 'no DONE line'}")
        rc, out = ftlib.run(["docker", "exec", "-i", c.node(client), "python3", "-", "readall", c.ip(client), ten_cql],
                            timeout=300, stdin=script)
        with open(os.path.join(a.out, "batch-read-at-all.json"), "w") as f:
            f.write(out)
        try:
            found = json.loads(out.strip().splitlines()[-1])
        except (ValueError, IndexError) as e:
            raise RuntimeError(f"the read at ALL failed (exit {rc}): {out[-400:]}") from e
        pat, obs = set(found["Patient"]), set(found["Observation"])
        half = sorted(pat ^ obs)
        r.measure("cql_batches", {"sent": len(sent), "acknowledged": len(acked), "errors": len(errors),
                                  "unanswered": len(sent - acked - set(errors)),
                                  "both_rows_at_all": len(pat & obs), "half_applied": len(half)})
        r.measure("cql_errors_by_type", ftlib.histogram(v.split()[0] for v in errors.values()))
        # In flight at the kill: sent before it (the stream's own clock), and
        # answered after it or never. A batch sent after the kill that failed
        # never reached the coordinator: a client-side observation only.
        kill_at = r.t0 + t_kill
        in_flight = sorted(b for b in sent if sent_at[b] < kill_at and answered_at.get(b, kill_at) >= kill_at)
        after_kill_errors = sum(1 for b in errors if sent_at.get(b, 0) >= kill_at)
        # On the coordinator's connection when it closed: the kill hit them,
        # whatever the clocks say (the kill event is stamped before docker
        # kill runs, so CI's are all "sent after" it).
        shutdown = sorted(b for b, e in errors.items() if e.split()[:1] == ["ConnectionShutdown"])
        r.measure("cql_batches_in_flight_at_the_kill", {"sent_before_answered_after_or_never": len(in_flight),
                                                         "errors_on_batches_sent_after_the_kill": after_kill_errors,
                                                         "answered_connection_shutdown": len(shutdown)})
        r.check("the kill hit batches in flight on the coordinator (sent before it, answered after it or never)",
                bool(in_flight or shutdown), f"{len(in_flight)} in flight, e.g. {in_flight[:5]}; {len(shutdown)} "
                                 f"answered ConnectionShutdown, e.g. {shutdown[:5]}; {len(sent)} sent, "
                                 f"{len(acked)} acknowledged, {len(errors)} answered with an error "
                                 f"({after_kill_errors} of them sent after the kill)", level="info")
        r.check("every batch has both rows or neither, at ALL, before any repair", not half,
                f"{len(pat & obs)} complete; half-applied: {half[:10]}")
        missing = sorted(acked - (pat & obs))
        r.check("every acknowledged batch has both rows at ALL", not missing, f"missing: {missing[:10]}")
        unacked_done = sorted((sent - acked) & pat & obs)
        r.measure("unacknowledged_batches_complete_at_all", len(unacked_done))
        delta = {n: (replayed_after[n] - replayed_before[n]) if None not in (replayed_after[n], replayed_before[n]) else None
                 for n in survivors}
        r.measure("batchlog_total_batches_replayed_delta", delta)
        r.check("a surviving node replayed a batch from its batchlog", any(d for d in delta.values() if d),
                f"TotalBatchesReplayed delta per node {delta}; 0 means no batch of the kill's was left in a batchlog "
                "(each finished or never logged), so the replay path was not exercised this run", level="info")

        # 2. hfs: the tag check during the run, then repair and the final state.
        r.measure("searches_during_load", load.searches)
        r.check("no search returned a resource whose identifier is not the value searched for",
                not load.stale, f"{load.searches} searches; stale hits: {load.stale[:5]}")
        recs = r.requests_snapshot()  # the load stopped (load.stop) before the readback
        bounds = [("before the kill", 0), ("node down", t_kill), ("after the restart", t_up)]
        r.measure("hfs_statuses_by_phase", ftlib.statuses_by_phase(recs, bounds, ops=("update", "search")))
        ok, took = c.repair(victim)
        r.check("nodetool repair on the restarted node", ok, f"{took} s")
        current = {}
        for rid in ids:
            g = h.get(ten, rid, phase="final")
            current[rid] = (g.version, ftlib.Hfs.ident(g.json) if g.status == 200 else None)
        at_all = c.resources_at_all(ten, "Patient", ids)
        diff = {rid: (current[rid][0], (at_all.get(rid) or {}).get("version_id")) for rid in ids
                if current[rid][0] != (at_all.get(rid) or {}).get("version_id")}
        r.check("each resource's version through REST equals resources at ALL", not diff, f"REST vs ALL: {diff}")
        lost = {rid: v for rid in ids for (g, v) in load.acked[rid][-1:] if (current[rid][0] or 0) < v}
        r.check("no acknowledged update lost (current version >= last 200)", not lost, f"{lost}")
        live = {rid: cur[1] for rid, cur in current.items()}
        ftlib.check_index_final(r, h, c, ten, live, old_values=load.old_values(live))
        # Every check is recorded; without a batch the kill hit, the row's
        # scenario did not happen, so it ends as not run, never as passed.
        # A check that failed still fails the row: not run must not hide it.
        if not (in_flight or shutdown) and any(x["status"] == "FAIL" for x in r.checks):
            r.note("the kill hit no CQL batch in flight: the mid-batch fault was not exercised, and the row "
                   "FAILED on the checks above")
        elif not (in_flight or shutdown):
            raise ftlib.NotReady("the kill hit no CQL batch in flight (none sent before it and answered after it or "
                                 "never, none answered ConnectionShutdown): the mid-batch fault was not exercised")

    return ftlib.main_guard(r, body)


if __name__ == "__main__":
    sys.exit(main())
