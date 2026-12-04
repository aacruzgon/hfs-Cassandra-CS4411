#!/usr/bin/env python3
"""Load a dataset into hfs on Cassandra, then page through it by `next` links.

    python3 .github/scripts/cassandra-paging-100k/paging_100k.py \
        --base http://127.0.0.1:8080 \
        --dataset patient-observation-100000.ndjson \
        --batches /tmp/batches \
        --tenant test-paging100k-202611281931 \
        --container hfs-cassandra-1 \
        --report /tmp/paging-report.json

This is the paging half of #129's exit criterion: "paging through all 100,000
benchmark resources, with no writes during the run, yields exactly 100,000
distinct ids" (`docs/Cassandra/development-roadmap.md`, 6d). ADR-
anastasiabryz-0008 makes it a report-only CI job started by hand,
`.github/workflows/cassandra-paging-100k.yml`, and the script lives with that
job, as the other report-only jobs' scripts do (`.github/scripts/<job>/`).

The run has four steps:

1. Load. It posts each batch Bundle that
   `docs/Cassandra/datasets/ndjson_to_batches.py` wrote to
   `POST /`, and checks every `entry[].response.status` (a batch answers 200
   even when entries fail).
2. Check that nothing is left to write. It counts `pending_index_writes`
   rows for the tenant in the buckets of the load's hours, one partition per
   shard, through `cqlsh` in the node's container (`--container`). It does
   one partition at a time because a full scan fails with
   `READ_TOO_MANY_TOMBSTONES` on a node that tests have used.
3. Page every resource type of the dataset, once per `--counts` value, by
   following `next` from `<type>?_count=N`. The ids must be exactly the
   dataset's, once each, in `(lastUpdated DESC, id DESC)`, with no
   `previous` link and with `_summary=count` agreeing.
4. Check again that no intent appeared: no writes during the run (walkthrough
   G21: keyset paging on a changing key can skip a resource updated
   mid-run).

hfs must serve the tenant as its default (`HFS_DEFAULT_TENANT`), started from
the repository root so that it loads the spec SearchParameters, and the tenant
must be fresh. The script needs Python 3.9 or later and nothing else.

Exit status: 0 when every check passes, 1 when one fails (the report says
which), 2 when the run could not be done.
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set

# `write.rs`'s INTENT_SHARDS: intents are spread over this many partitions per
# hourly bucket.
INTENT_SHARDS = 16
TIMEOUT = 120


class Unusable(Exception):
    """The run could not be done; the message says why."""


def request(url: str, body: Optional[bytes] = None):
    headers = {"Accept": "application/fhir+json"}
    if body is not None:
        headers["Content-Type"] = "application/fhir+json"
    req = urllib.request.Request(url, data=body, headers=headers,
                                 method="POST" if body is not None else "GET")
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            status, payload = resp.status, resp.read()
    except urllib.error.HTTPError as error:
        status, payload = error.code, error.read()
    except (urllib.error.URLError, OSError) as error:
        raise Unusable(f"{url}: {error}")
    try:
        parsed = json.loads(payload)
    except ValueError:
        parsed = {"unparsed": payload[:500].decode("utf-8", "replace")}
    return status, parsed, time.monotonic() - started


def load(base: str, batches: Path) -> dict:
    files = sorted(batches.glob("batch-*.json"))
    if not files:
        raise Unusable(f"{batches} holds no batch-*.json")
    rows, failures = [], []
    started = time.monotonic()
    for path in files:
        status, bundle, took = request(base + "/", path.read_bytes())
        statuses = [e.get("response", {}).get("status", "?")
                    for e in bundle.get("entry", [])]
        bad = [s for s in statuses if not s.startswith(("200", "201"))]
        rows.append({"batch": path.name, "http": status,
                     "entries": len(statuses), "bad": len(bad),
                     "seconds": round(took, 3)})
        if status != 200 or bad or not statuses:
            failures.append({"batch": path.name, "http": status,
                             "bad": bad[:5], "body": bundle.get("unparsed")})
    return {"batches": len(files), "entries": sum(r["entries"] for r in rows),
            "failed_batches": failures, "seconds": round(time.monotonic() - started, 1),
            "slowest_batch_s": max(r["seconds"] for r in rows), "per_batch": rows}


def hour_buckets(start: datetime, end: datetime) -> List[str]:
    hour = start.replace(minute=0, second=0, microsecond=0)
    buckets = []
    while hour <= end:
        buckets.append(hour.strftime("%Y-%m-%dT%H"))
        hour += timedelta(hours=1)
    return buckets


def pending(container: str, tenant: str, buckets: List[str]) -> dict:
    statements = " ".join(
        "SELECT count(*) FROM helios.pending_index_writes "
        f"WHERE bucket='{bucket}' AND shard={shard} AND tenant_id='{tenant}' ALLOW FILTERING;"
        for bucket in buckets for shard in range(INTENT_SHARDS))
    try:
        out = subprocess.run(
            ["docker", "exec", container, "cqlsh", "--request-timeout=60", "-e", statements],
            capture_output=True, text=True, timeout=300, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise Unusable(f"cqlsh in {container}: {error}")
    # Each count is a line of its own, right-aligned under the header. Other
    # lines, such as a tombstone warning, can hold numbers too.
    counts = [int(line) for line in out.stdout.splitlines()
              if line.strip().isdigit() and line.startswith(" ")]
    if len(counts) != len(buckets) * INTENT_SHARDS:
        raise Unusable(f"cqlsh answered {len(counts)} of {len(buckets) * INTENT_SHARDS} "
                       f"partitions: {out.stderr.strip()[:500]}")
    return {"buckets": buckets, "partitions": len(counts), "rows": sum(counts)}


def instant(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def page_type(base: str, rtype: str, count: int, expected: Set[str]) -> dict:
    url: Optional[str] = f"{base}/{rtype}?_count={count}"
    pages, previous_links, over_count = 0, 0, 0
    seen: Counter = Counter()
    keys, boundaries, times = [], [], []
    started = time.monotonic()
    while url:
        status, bundle, took = request(url)
        if status != 200:
            raise Unusable(f"{url}: HTTP {status}: {json.dumps(bundle)[:500]}")
        pages += 1
        times.append(took)
        links = {link["relation"]: link["url"] for link in bundle.get("link", [])}
        previous_links += "previous" in links or "prev" in links
        entries = [e["resource"] for e in bundle.get("entry", [])]
        over_count += len(entries) > count
        if keys and entries:
            boundaries.append((keys[-1][0], instant(entries[0]["meta"]["lastUpdated"])))
        for resource in entries:
            seen[resource["id"]] += 1
            keys.append((instant(resource["meta"]["lastUpdated"]), resource["id"]))
        url = links.get("next")
    got = set(seen)
    _, summary, _ = request(f"{base}/{rtype}?_summary=count")
    return {
        "pages": pages, "returned": sum(seen.values()), "distinct": len(got),
        "expected": len(expected), "duplicates": sum(1 for n in seen.values() if n > 1),
        "missing": len(expected - got), "unexpected": len(got - expected),
        "order_breaks": sum(1 for a, b in zip(keys, keys[1:]) if a < b),
        "pages_over_count": over_count, "previous_links": previous_links,
        "summary_count_total": summary.get("total"),
        "neighbour_pairs_sharing_lastUpdated": sum(
            1 for a, b in zip(keys, keys[1:]) if a[0] == b[0]),
        "page_boundaries": len(boundaries),
        "boundaries_inside_a_tie": sum(1 for a, b in boundaries if a == b),
        "seconds": round(time.monotonic() - started, 1),
        "slowest_page_s": round(max(times), 3),
        "missing_sample": sorted(expected - got)[:5],
        "duplicate_sample": [i for i, n in seen.items() if n > 1][:5],
    }


def passed(result: dict) -> bool:
    return (result["distinct"] == result["expected"] == result["returned"]
            and result["duplicates"] == result["missing"] == result["unexpected"] == 0
            and result["order_breaks"] == result["pages_over_count"] == 0
            and result["previous_links"] == 0
            and result["summary_count_total"] == result["expected"])


def run(args: argparse.Namespace) -> dict:
    expected: Dict[str, Set[str]] = {}
    with open(args.dataset, encoding="utf-8") as lines:
        for line in lines:
            resource = json.loads(line)
            expected.setdefault(resource["resourceType"], set()).add(resource["id"])
    total = sum(len(ids) for ids in expected.values())
    report: dict = {"tenant": args.tenant, "dataset": str(args.dataset),
                    "expected_distinct": total, "checks": {}}

    load_start = datetime.now(timezone.utc)
    report["load"] = load(args.base, args.batches)
    buckets = hour_buckets(load_start, datetime.now(timezone.utc))
    report["checks"]["load"] = not report["load"]["failed_batches"] and \
        report["load"]["entries"] == total
    if args.container:
        report["pending_before"] = pending(args.container, args.tenant, buckets)
        report["checks"]["no_pending_before"] = report["pending_before"]["rows"] == 0
    else:
        report["pending_checks"] = "skipped: no --container"

    report["paging"] = {}
    for count in args.counts:
        results = {rtype: page_type(args.base, rtype, count, ids)
                   for rtype, ids in sorted(expected.items())}
        distinct = sum(r["distinct"] for r in results.values())
        report["paging"][str(count)] = {"types": results, "distinct_total": distinct}
        report["checks"][f"paging_{count}"] = distinct == total and all(
            passed(r) for r in results.values())
        print(f"_count={count}: {distinct} distinct of {total}", flush=True)

    if args.container:
        report["pending_after"] = pending(args.container, args.tenant, buckets)
        report["checks"]["no_pending_after"] = report["pending_after"]["rows"] == 0
    report["pass"] = all(report["checks"].values())
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base", required=True, help="hfs base URL")
    parser.add_argument("--dataset", required=True, type=Path, help="the dataset NDJSON")
    parser.add_argument("--batches", required=True, type=Path,
                        help="ndjson_to_batches.py's output for the same dataset")
    parser.add_argument("--tenant", required=True, help="hfs's HFS_DEFAULT_TENANT")
    parser.add_argument("--container", help="the Cassandra container, for the intent "
                        "checks; without it they are skipped and the report says so")
    parser.add_argument("--counts", default="1000,37",
                        type=lambda s: [int(n) for n in s.split(",")],
                        help="page sizes to page at (default: 1000,37)")
    parser.add_argument("--report", required=True, type=Path, help="where the JSON report goes")
    args = parser.parse_args()
    try:
        report = run(args)
    except (Unusable, OSError, ValueError, KeyError) as error:
        print(f"paging_100k: {error}", file=sys.stderr)
        return 2
    args.report.write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(json.dumps({"checks": report["checks"], "pass": report["pass"]}))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
