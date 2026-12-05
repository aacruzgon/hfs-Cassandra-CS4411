#!/usr/bin/env python3
"""Row 4, "Concurrent updates" (roadmap section 6), on the three-node cluster.

32 clients update one Patient at the same moment (a barrier), in rounds:

- with If-Match: every client sends the version read before the round.
  Expected: at most one 200 per round, with the next version; every other
  writer 409 or 412; on the cluster a 504 is also accepted from any writer
  (ADR-aacruzgon-0072 decision 4, issue #77), and a 504'd write may have
  applied. The invariants checked instead: the round moved the version by at
  most one; the new version holds the 200 winner's content, or a 504'd
  client's when nobody got 200; every version from 1 to the last reads back
  (vread), so the history has no gap; no 200 was lost.
- without If-Match: every 200 has a distinct version and holds its client's
  content; a 409 only when the retry budget ran out (ADR-aacruzgon-0024), a
  504 accepted; the versions the round added are exactly the 200s plus the
  504s that applied, one client each, with no gap.
- in every round: a 412 only when the version moved (R4, R4B and R5
  http.html#concurrency: "If the version id given in the If-Match header does
  not match, the server returns a 412 Precondition Failed status code instead
  of updating the resource"), so a round that added no version answers no 412;
  and every round adds a version unless some answer was a 504 (all clients
  sent the current version, or no condition, so a refusal means another
  client's write won, and a winner answers 200, or 504 when its outcome was
  unknown).

A version that a 504'd write applied has no version row until the sweeper
writes it, so its vread may answer 404 until the sweep (section 6, "CAS then
crash": "vread of N+1 is 404 if the kill came before step 4, and correct
after the sweep"). The round's vreads retry a 404 until one deadline shared
by the whole round, the sweeper's wait (FT_SWEEPER_WAIT_S, poll plus grace
plus a margin) from the round's first 404, before counting it; the final
no-gap check has one such deadline for all its vreads. So a vread that never
settles costs one wait per round, not one per version, and a regression
fails the row in minutes instead of stopping the whole run at its timeout;
once a round has waited it out with a version still missing (the row has
failed), later rounds and the final check do not wait again.

Then, after the sweeper's wait, the final index state: search by the current
identifier finds the resource, every older value finds nothing, count is 1,
and no intent is left. "Final index state equals a fresh extraction" is
checked through search here; the raw comparison is the in-process test
crash_tests::concurrent_updates_end_with_the_index_equal_to_a_fresh_extraction.

History (_history) answers 501 on Cassandra, so the history is read by vread.
"""

import argparse
import sys
import threading
import time

import ftlib

EXPECTED = ("32 clients updating the same resource. With If-Match: exactly one 200 per version, every other writer "
            "409 or 412. Without it: every PUT succeeds with a distinct version and no history gap; 409 only after "
            "four definite misses in a row. On the three-node cluster a 504 is also an accepted answer to any writer, "
            "and the test then checks the invariants: no history gap, one winner per version, no lost write. "
            "Final index state equals a fresh extraction")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--clients", type=int, default=32)
    ap.add_argument("--if-match-rounds", type=int, default=5)
    ap.add_argument("--unconditional-rounds", type=int, default=2)
    ap.add_argument("--no-accept-504", dest="accept_504", action="store_false",
                    help="the single node's rule: a 504 fails the round")
    a = ap.parse_args()

    r = ftlib.Report("row 4", "Concurrent updates, 32 clients, RF 3", a.out, EXPECTED)
    c, h = ftlib.Cluster(r), ftlib.Hfs(r, timeout=60)
    ten = ftlib.tenant("row4")
    allowed_cond = {200, 409, 412} | ({504} if a.accept_504 else set())
    allowed_uncond = {200, 409} | ({504} if a.accept_504 else set())

    def fire(rid, version, rnd_no, if_match):
        """All clients at once; [(client, value, status, version)]."""
        barrier = threading.Barrier(a.clients)
        results = [None] * a.clients

        def one(k):
            value = f"{rid}-r{rnd_no}-c{k}"
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                return  # another client could not start; fire() raises
            resp = h.put(ten, rid, value, if_match=version if if_match else None, round=rnd_no, client=k)
            results[k] = (k, value, resp.status, resp.version)

        threads, started = [threading.Thread(target=one, args=(k,)) for k in range(a.clients)], []
        try:
            for t in threads:
                t.start()
                started.append(t)
        except BaseException:
            # The clients already started wait at the barrier for the rest:
            # release them, so the row ends instead of hanging.
            barrier.abort()
            for t in started:
                t.join()
            raise
        for t in threads:
            t.join()
        return results

    def body():
        ftlib.preflight(r, c, h)
        resp, rid = h.create(ten, "row4-r0", phase="setup")
        if resp.status != 201:
            raise ftlib.NotReady(f"create answered {resp.status}")
        written = ["row4-r0"]  # every value the history holds, oldest first
        version_of = {1: "row4-r0"}
        statuses_all = []
        problems, progress, false_412, no_winner, settled = [], [], [], [], []
        gave_up = False  # a round's vread still 404 after the sweeper's wait
        answered = {}  # every value sent so far -> its status, for a 504 that applies late
        cond = {}  # every value sent so far -> the If-Match version it named, or None (unconditional)
        first_at = {"row4-r0": 1}  # each stored content -> the first version that held it, across all rounds
        read_to = 1  # every version up to this one has been read and its content attributed

        def late_ok(value, v):
            """A 504'd write may apply late, but only as its request allowed:
            a conditional one at the version after its If-Match (anything else
            would be the 412 the condition demands), an unconditional one at
            any version."""
            return answered.get(value) == 504 and (cond.get(value) is None or cond[value] + 1 == v)

        def not_late(value, v):
            if value not in answered:
                return "which no client sent"
            if answered[value] == 504:
                return f"a 504'd write with If-Match {cond[value]}, which may apply only at v{cond[value] + 1}"
            return f"which answered {answered[value]}"

        def first_store(v, value, where):
            """A client's content is stored at one version only, whatever round reads it."""
            at = first_at.setdefault(value, v)
            if at != v:
                problems.append(f"{where}: {value!r} at v{v} too, first at v{at}")

        def between(v0, deadline, where):
            """Versions that appeared outside any round's snapshots (after one
            round's last read, before the next round's first, or after the last
            round): each must hold a value a client sent and that answered 504
            (its write applied late), stored nowhere else."""
            nonlocal read_to
            for v in range(read_to + 1, (v0 or 0) + 1):
                vr, _ = h.vread_settled(ten, rid, v, deadline, phase=where)
                if vr.status != 200:
                    problems.append(f"{where}: v{v} appeared between rounds and vread answers {vr.status}")
                    continue
                value = ftlib.Hfs.ident(vr.json)
                version_of[v] = value
                if late_ok(value, v):
                    r.note(f"{where}: version {v} holds {value!r}, a 504 that applied late, between rounds")
                else:
                    problems.append(f"{where}: v{v} appeared between rounds holding {value!r}, {not_late(value, v)}")
                first_store(v, value, where)
                written.append(value)
            read_to = max(read_to, v0 or 0)

        n = 0
        for if_match, rounds in ((True, a.if_match_rounds), (False, a.unconditional_rounds)):
            for _ in range(rounds):
                n += 1
                # The pre-round read must give the version: without it an
                # If-Match round would go out unconditional (Hfs.put omits the
                # header for None) and change the resource before the row stops.
                for _ in range(5):
                    before = h.get(ten, rid, round=n)
                    if before.status == 200 and before.version:
                        break
                    time.sleep(1)
                v0 = before.version if before.status == 200 else None
                if not v0:
                    problems.append(f"round {n}: no version to start from (the read answered {before.status} "
                                    f"five times); round not sent")
                    continue
                between(v0, ftlib.SettleDeadline(0 if gave_up else None), f"before round {n}")
                res = fire(rid, v0, n, if_match)
                time.sleep(1)  # an unknown outcome's CAS may still be landing
                after = h.get(ten, rid, round=n)
                v1 = after.version
                st = [s for (_, _, s, _) in res]
                statuses_all += st
                hist = ftlib.histogram(st)
                r.log(f"round {n} ({'If-Match' if if_match else 'unconditional'}): v{v0} -> v{v1}, statuses {hist}")
                by_value = {value: (k, s, v) for (k, value, s, v) in res}
                answered.update({value: s for (_, value, s, _) in res})
                cond.update({value: (v0 if if_match else None) for (_, value, _, _) in res})
                # Read every version the round added.
                added = {}
                # One sweeper wait for the whole round; none once a round has
                # already waited it out with a version still missing.
                deadline = ftlib.SettleDeadline(0 if gave_up else None)
                for v in range(v0 + 1, (v1 or v0) + 1):
                    vr, waited = h.vread_settled(ten, rid, v, deadline, round=n)
                    if vr.status == 404:
                        gave_up = True
                    if waited:
                        settled.append((n, v, vr.status, waited))
                    added[v] = ftlib.Hfs.ident(vr.json) if vr.status == 200 else f"vread {vr.status}"
                    version_of[v] = added[v]
                    if vr.status == 200:
                        first_store(v, added[v], f"round {n}")
                read_to = max(read_to, v1 or v0)
                bad = [s for s in st if s not in (allowed_cond if if_match else allowed_uncond)]
                if bad:
                    problems.append(f"round {n}: statuses outside the accepted set: {ftlib.histogram(bad)}")
                winners = [(k, value, v) for (k, value, s, v) in res if s == 200]
                for v, value in added.items():
                    if value not in by_value:
                        if late_ok(value, v):
                            r.note(f"round {n}: version {v} holds {value!r}, an earlier round's 504 that applied late")
                        else:
                            problems.append(f"round {n}: version {v} holds {value!r}, no client of this round's, "
                                            f"{not_late(value, v)}")
                        continue
                    k, s, ver = by_value[value]
                    if s == 200 and ver != v:
                        problems.append(f"round {n}: client {k} got 200 with v{ver} but its content is at v{v}")
                    if s not in (200, 504):
                        problems.append(f"round {n}: client {k} got {s} but its write is at v{v}")
                    if s == 504 and not late_ok(value, v):
                        problems.append(f"round {n}: client {k}'s 504'd write is at v{v}, {not_late(value, v)}")
                for (k, value, v) in winners:
                    if added.get(v) != value:
                        problems.append(f"round {n}: client {k}'s 200 at v{v} is lost (v{v} holds {added.get(v)!r})")
                if not added and 504 not in st:
                    progress.append(f"round {n}: no version added, and no answer was a 504: {hist}")
                if 412 in st and not added:
                    false_412.append(f"round {n}: {st.count(412)} x 412 while the version stayed at v{v0}, "
                                     f"the If-Match version")
                if 200 not in st:
                    no_winner.append(n)
                if len(set(added.values())) != len(added):
                    problems.append(f"round {n}: one client's content at two versions {added}")
                if if_match:
                    if len(winners) > 1:
                        problems.append(f"round {n}: {len(winners)} clients got 200 for one version")
                    if (v1 or 0) - v0 > 1:
                        problems.append(f"round {n}: the version moved from {v0} to {v1} under If-Match {v0}")
                else:
                    applied_504 = sum(1 for value in added.values() if answered.get(value) == 504)
                    if len(added) != len(winners) + applied_504:
                        problems.append(f"round {n}: {len(added)} versions added, {len(winners)} 200s and "
                                        f"{applied_504} 504s applied")
                    if len({v for (_, _, v) in winners}) != len(winners):
                        problems.append(f"round {n}: two 200s with one version")
                r.measure(f"round_{n}", {"if_match": if_match, "from": v0, "to": v1, "statuses": hist,
                                         "504_applied": sum(1 for value in added.values()
                                                            if by_value.get(value, (0, 0))[1] == 504)})
                written += [added[v] for v in sorted(added)]
        # One final read is the boundary for everything after it: every version
        # up to it is attributed (the late-504 rules included) before the
        # verdict, and the history check reads the same versions.
        final = h.get(ten, rid, phase="final")
        between(final.version, ftlib.SettleDeadline(0 if gave_up else None), "after the last round")
        r.measure("statuses_all_rounds", ftlib.histogram(statuses_all))
        r.check("every round kept the invariants (winners, versions, contents)", not problems, "; ".join(problems[:8]))
        r.check("a 412 only when the version moved (no 412 in a round that added no version)", not false_412,
                "; ".join(false_412[:6]))
        r.check("every round added a version unless some answer was a 504", not progress, "; ".join(progress[:6]))
        r.measure("vread_404_until_the_sweep", settled)
        r.check("every round had a 200 (a round without one is allowed on RF 3 when a 504 answered)", not no_winner,
                f"rounds with no 200: {len(no_winner)} of {n} {no_winner}", level="info")
        final_deadline = ftlib.SettleDeadline(0 if gave_up else None)  # one wait for the whole check
        gaps = []
        for v in range(1, final.version + 1):
            vr, _ = h.vread_settled(ten, rid, v, final_deadline, phase="final")
            if vr.status != 200:
                gaps.append((v, vr.status))
        r.check("no history gap: vread of every version 1..current answers 200", not gaps,
                f"current v{final.version}; gaps {gaps}")
        r.check("a 504 was seen (issue #77's answer on RF 3)", 504 in statuses_all,
                f"{statuses_all.count(504)} of {len(statuses_all)} answers", level="info")
        cur = ftlib.Hfs.ident(final.json)
        old = [v for v in written if v != cur]
        ftlib.check_index_final(r, h, c, ten, {rid: cur}, old_values={rid: old[:1] + old[-12:]})

    return ftlib.main_guard(r, body)


if __name__ == "__main__":
    sys.exit(main())
