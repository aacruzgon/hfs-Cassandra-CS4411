#!/usr/bin/env python3
"""Row 4, "Concurrent updates", on the single node, through hfs (roadmap section 6).

Section 6: "With `If-Match`: exactly one 200 per version, and every other writer gets 409 or 412.
Without it: every PUT succeeds with a distinct version and the history has no gap; a PUT answers
409 only after four definite misses in a row, which is the retry budget running out
(ADR-aacruzgon-0024, section 7's last trigger). ... Final index state equals a fresh extraction."

If-Match: FT_ROUNDS rounds (default 10). In each, 32 clients send `PUT /Patient/p` with
`If-Match: W/"<current>"`, each with its own body, released together. Unconditional: FT_UNCOND_ROUNDS
rounds (default 3) of 32 PUTs of `/Patient/q` with no If-Match; each 409 must name, as the version it
expected, one at least 3 past the round's start (CONFLICT, below). History is read with vread
(Cassandra answers `_history` with 501; persistence README, Cassandra column). Then the grace-0
sweep and consistency check (RV22).
"""

import os
import re
import sys
import threading
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ftlib  # noqa: E402

CLIENTS = 32
GENDERS = ["male", "female", "other", "unknown"]
# An unconditional PUT's 409 (crates/rest/src/error.rs, VersionConflict) says in its issue's details.text
# "Expected version E, but found A", E the version its last turn read (upsert.rs, `budget_exhausted`). Each of its four turns reads the
# row and conditions its CAS on that version, and a definite miss means a newer version was committed, so
# each turn reads a newer version than the one before: after four misses E is at least the round's start
# + 3, and A is past E. A 409 after fewer turns names an earlier version.
CONFLICT = re.compile(r"Expected version (\d+), but found (\d+)")


def race(base, tenant, pid, bodies, if_match):
    """Sends one PUT per body, all released by one barrier; returns [(body, Response)]."""
    gate = threading.Barrier(len(bodies))
    out = [None] * len(bodies)

    def one(n):
        headers = {"If-Match": f'W/"{if_match}"'} if if_match is not None else {}
        gate.wait()
        out[n] = (bodies[n], ftlib.request(base, "PUT", f"/Patient/{pid}", tenant, bodies[n], headers, timeout=60))

    threads = [threading.Thread(target=one, args=(n,)) for n in range(len(bodies))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out


def vread_all(base, tenant, pid, last):
    """(versions 1..last all 200, last+1 is 404, {version: identifier value})."""
    values, ok = {}, True
    for v in range(1, last + 1):
        r = ftlib.request(base, "GET", f"/Patient/{pid}/_history/{v}", tenant)
        if r.status != 200:
            ok = False
            continue
        values[v] = r.json()["identifier"][0]["value"]
    after = ftlib.request(base, "GET", f"/Patient/{pid}/_history/{last + 1}", tenant).status
    return ok, after == 404, values


def main():
    cfg = ftlib.Config()
    res = ftlib.Result(cfg, "row04", "Concurrent updates (32 clients, If-Match and unconditional)")
    tenant = cfg.tenant("row04")
    rounds = int(os.environ.get("FT_ROUNDS", "10"))
    uncond_rounds = int(os.environ.get("FT_UNCOND_ROUNDS", "3"))
    hfs = ftlib.Hfs(cfg, "row04")
    hfs.start()
    base = hfs.base
    try:
        # ---- If-Match
        r = ftlib.request(base, "PUT", "/Patient/p", tenant, ftlib.patient("p", "v1"))
        res.check("if-match: Patient/p created at version 1", r.status in (200, 201) and r.etag_version() == 1,
                  f"{r.status} {r.body[:200]}")
        statuses, one_winner, versions_ok, losers_ok = Counter(), True, True, True
        winners = {}
        for rnd in range(rounds):
            current = 1 + rnd
            bodies = [ftlib.patient("p", f"r{rnd}-c{n}", gender=GENDERS[(n + rnd) % 4]) for n in range(CLIENTS)]
            out = race(base, tenant, "p", bodies, current)
            won = [(b, resp) for b, resp in out if resp.status == 200]
            lost = [resp for _, resp in out if resp.status != 200]
            statuses.update(resp.status for _, resp in out)
            if len(won) != 1:
                one_winner = False
                res.note(f"round {rnd}: {len(won)} answers 200")
                if not won:
                    break
            body, resp = won[0]
            if resp.etag_version() != current + 1:
                versions_ok = False
            if any(x.status not in (409, 412) for x in lost):
                losers_ok = False
            winners[current + 1] = body["identifier"][0]["value"]
        res.check("if-match: exactly one 200 per round", one_winner, f"{dict(statuses)}")
        res.check("if-match: every other writer gets 409 or 412", losers_ok, f"{dict(statuses)}")
        res.check("if-match: each winner's ETag is the next version", versions_ok)
        res.measure("if_match_statuses", dict(sorted(statuses.items())))
        last = 1 + len(winners)
        all_ok, next_404, values = vread_all(base, tenant, "p", last)
        res.check("if-match: vread of every version answers 200, the next one 404 (no gap)", all_ok and next_404,
                  f"last {last}")
        res.check("if-match: each version holds its round's winning body",
                  all(values.get(v) == val for v, val in winners.items()), f"{values} vs {winners}")
        # The control: one stale If-Match with no race. R4 http.html#concurrency: "If the version id
        # given in the If-Match header does not match, the server returns a 412 Precondition Failed".
        stale = ftlib.request(base, "PUT", "/Patient/p", tenant, ftlib.patient("p", "stale"), {"If-Match": 'W/"1"'})
        res.measure("stale_if_match_status", stale.status)
        res.check("if-match control: a stale If-Match with no race answers 412", stale.status == 412,
                  f"{stale.status}")

        # ---- unconditional
        r = ftlib.request(base, "PUT", "/Patient/q", tenant, ftlib.patient("q", "v1"))
        res.check("unconditional: Patient/q created at version 1", r.status in (200, 201), f"{r.status}")
        ustatuses, distinct, current = Counter(), True, 1
        accepted_only = True
        early = []
        sent_values = {}
        for rnd in range(uncond_rounds):
            bodies = [ftlib.patient("q", f"u{rnd}-c{n}", gender=GENDERS[n % 4]) for n in range(CLIENTS)]
            out = race(base, tenant, "q", bodies, None)
            ustatuses.update(resp.status for _, resp in out)
            oks = [(b, resp.etag_version()) for b, resp in out if resp.status == 200]
            if any(resp.status not in (200, 409) for _, resp in out):
                accepted_only = False
            for _, resp in out:
                if resp.status != 409:
                    continue
                issue = ((resp.json() or {}).get("issue") or [{}])[0]
                text = str(issue.get("diagnostics") or (issue.get("details") or {}).get("text") or "")
                m = CONFLICT.search(text)
                if not (m and current + 3 <= int(m.group(1)) < int(m.group(2)) <= current + len(oks)):
                    early.append((rnd, current, text or resp.body[:200]))
            # A 200 with no numeric ETag fails this check, rather than the sort.
            got = sorted(v for _, v in oks if v is not None)
            if len(got) != len(oks) or got != list(range(current + 1, current + 1 + len(oks))):
                distinct = False
                res.note(f"unconditional round {rnd}: versions {[v for _, v in oks]}")
            for b, v in oks:
                if v is not None:
                    sent_values[v] = b["identifier"][0]["value"]
            current += len(oks)
        res.measure("unconditional_statuses", dict(sorted(ustatuses.items())))
        res.check("unconditional: every answer is 200 or 409 (no 5xx)", accepted_only, f"{dict(ustatuses)}")
        res.measure("unconditional_409s_without_four_misses", len(early))
        res.check("unconditional: each 409 expected a version at least 3 past its round's start (four definite "
                  "misses, the retry budget)", not early, f"{len(early)} (round, start, diagnostics): {early[:3]}")
        res.check("unconditional: the 200s carry distinct versions with no gap", distinct)
        r = ftlib.request(base, "GET", "/Patient/q", tenant)
        res.check("unconditional: read answers the last version", r.etag_version() == current,
                  f"{r.etag_version()} vs {current}")
        all_ok, next_404, values = vread_all(base, tenant, "q", current)
        res.check("unconditional: vread of every version answers 200, the next one 404 (no gap)",
                  all_ok and next_404)
        res.check("unconditional: each version holds the body its 200 answered for",
                  all(values.get(v) == val for v, val in sent_values.items()))

        # ---- search sees each resource at its current version only
        p_last = winners.get(last)
        q_last = sent_values.get(current)
        ids_p, _, err_p = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{p_last}")
        ids_q, _, err_q = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{q_last}")
        res.check("search: the current version's identifier finds each resource",
                  ids_p == ["p"] and ids_q == ["q"] and err_p is None and err_q is None,
                  f"{ids_p} {ids_q} {err_p} {err_q}")
        old = winners.get(last - 1, "p-v1")
        ids_old, _, err = ftlib.search_ids(base, tenant, f"identifier=urn:ft|{old}")
        # A failed search (a 503) is not an empty result.
        res.check("search: an earlier version's identifier finds nothing", ids_old == [] and err is None,
                  f"{ids_old} {err}")
        total, status = ftlib.count(base, tenant)
        res.check("count: 2 Patients", total == 2, f"{total} ({status})")
    finally:
        hfs.stop()
    ftlib.consistency_check(cfg, res, "after")
    return res.finish()


if __name__ == "__main__":
    sys.exit(main())
