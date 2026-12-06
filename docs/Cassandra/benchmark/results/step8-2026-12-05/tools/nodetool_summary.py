#!/usr/bin/env python3
"""One CSV row per Cassandra run and table, from the run's `nodetool` files.

    python3 -I tools/nodetool_summary.py RELEASE_TREE > nodetool-summary.csv

RELEASE_TREE is the release archive's top folder (`benchmark-results-step8-2026-12-05/`), where each
Cassandra run folder `<part>/cassandra/<size>/<op>/c<N>/run<K>/` (the mass update:
`named/massupdate/cassandra/<size>/massupdate/run<K>/`) holds `tablestats.txt`,
`tablestats-before.txt` and `tablehistograms.txt` as `bench.py` wrote them. Every value is copied as
the file's own text, so it can be traced back; nothing is converted or rounded.

What the columns mean (Cassandra 5.0.9, as `docs/Cassandra/benchmark/README.md` describes):
- `ts_*` come from `nodetool tablestats helios`, read just after the measured window.
  - **Tombstones per read** are `ts_avg_tombstones_per_slice` and `ts_max_tombstones_per_slice`, over the
    last five minutes, so they cover the window and part of the warm-up. 5.0.9's `tablehistograms` has no
    tombstone column.
  - `ts_local_read_count` and `ts_local_write_count` count from the node's start, at each restore;
    `*_before` is the same reading just before the window, so the window's own count is after less before
    (the mass update has no reading before).
  - `ts_local_*_latency_ms` is the mean since the node's start.
- `th_*` come from `nodetool tablehistograms helios.<table>`, also just after the window. These
  histograms decay over the node's life, so they include the warm-up and the load. Latencies are in
  microseconds, partition sizes in bytes. Only the seven tables the harness asks for have them.
"""
import csv
import pathlib
import re
import sys

TABLESTATS = [  # (column, label in tablestats)
    ("ts_avg_tombstones_per_slice", "Average tombstones per slice (last five minutes)"),
    ("ts_max_tombstones_per_slice", "Maximum tombstones per slice (last five minutes)"),
    ("ts_avg_live_cells_per_slice", "Average live cells per slice (last five minutes)"),
    ("ts_max_live_cells_per_slice", "Maximum live cells per slice (last five minutes)"),
    ("ts_local_read_count", "Local read count"),
    ("ts_local_write_count", "Local write count"),
    ("ts_local_read_latency_ms", "Local read latency"),
    ("ts_local_write_latency_ms", "Local write latency"),
    ("ts_sstable_count", "SSTable count"),
]
BEFORE = [("ts_local_read_count_before", "Local read count"), ("ts_local_write_count_before", "Local write count")]
HIST_COLUMNS = ["read_latency_us", "write_latency_us", "sstables", "partition_size_bytes", "cell_count"]
HIST_ROWS = [("p50", "50%"), ("p95", "95%"), ("p99", "99%"), ("max", "Max")]
HEADER = (["part", "backend", "size", "op", "concurrency", "run", "table"]
          + [c for c, _ in TABLESTATS] + [c for c, _ in BEFORE]
          + [f"th_{col}_{row}" for col in HIST_COLUMNS for row, _ in HIST_ROWS])


def parse_tablestats(path):
    """{table: {label: value text}}; a value keeps its text, without a trailing ' ms'."""
    tables, current = {}, None
    if not path.exists():
        return tables
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("Table: "):
            current = tables.setdefault(stripped[len("Table: "):], {})
        elif current is not None and ": " in stripped:
            label, value = stripped.split(": ", 1)
            current[label] = re.sub(r" ms$", "", value)
    return tables


def parse_tablehistograms(path):
    """{table: {row label: [5 value texts]}}."""
    tables, current = {}, None
    if not path.exists():
        return tables
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("== helios."):
            current = tables.setdefault(line[len("== helios."):].strip(), {})
            continue
        fields = line.split()
        if current is not None and len(fields) == 6 and fields[0] in {label for _, label in HIST_ROWS}:
            current[fields[0]] = fields[1:]
    return tables


def run_key(tree, run_dir):
    parts = run_dir.relative_to(tree).parts  # e.g. matrix/cassandra/10000/read/c8/run1
    i = parts.index("cassandra")
    part = "/".join(parts[:i])
    rest = parts[i + 1:]
    size, op = rest[0], rest[1]
    concurrency = rest[2][1:] if len(rest) == 4 else ""
    return [part, "cassandra", size, op, concurrency, rest[-1][len("run"):]]


def main():
    tree = pathlib.Path(sys.argv[1])
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(HEADER)
    run_dirs = sorted({p.parent for p in tree.rglob("tablestats.txt")})
    for run_dir in run_dirs:
        key = run_key(tree, run_dir)
        after = parse_tablestats(run_dir / "tablestats.txt")
        before = parse_tablestats(run_dir / "tablestats-before.txt")
        hist = parse_tablehistograms(run_dir / "tablehistograms.txt")
        for table in sorted(set(after) | set(hist)):
            row = key + [table]
            row += [after.get(table, {}).get(label, "") for _, label in TABLESTATS]
            row += [before.get(table, {}).get(label, "") for _, label in BEFORE]
            values = hist.get(table, {})
            row += [values.get(label, [""] * 5)[j] for j in range(5) for _, label in HIST_ROWS]
            writer.writerow(row)


if __name__ == "__main__":
    main()
