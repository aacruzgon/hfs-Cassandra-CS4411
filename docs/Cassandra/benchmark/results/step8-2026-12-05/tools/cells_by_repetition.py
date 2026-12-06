#!/usr/bin/env python3
"""Each matrix cell's three repetitions side by side, and the mean of their per-run values.

    python3 -I tools/cells_by_repetition.py [RESULTS_DIR]     # writes RESULTS_DIR/matrix/cells-by-repetition.csv

RESULTS_DIR defaults to this script's parent folder (the results tree). Standard library only.

How: the rows of `matrix/runs.csv` with `status == ok` are grouped by cell, (`backend`, `size`, `op`,
`concurrency`). For `p95_ok_ms` (95th-percentile latency of 2xx responses, ms), `ok_rps` (2xx responses
per second) and `drop_pct` (share of the schedule k6 dropped, %), the file gives each repetition's own
value (`_run1` to `_run3`, copied as `runs.csv` has it) and their arithmetic mean
(`_mean_of_per_run_values`, `statistics.mean` of the three values as floats, written in full, as
Python prints the float). Written in full, a mean rounds the same way as the presentation's
`tools/bench_means.py`, which computes the same float, even where the true mean ends in a 5.

**A mean of three per-run p95 values is not a pooled p95.** The p95 of all three runs' requests together
would need the per-request data, which is in no CSV. The mean of the per-run p95s is what the
presentation's slides use, and what `summary.csv`'s `p95_ok_ms_mean` holds. `summary.csv` averages
unrounded values, so the two can differ in its last digit.
"""
import csv
import pathlib
import statistics
import sys

METRICS = ("p95_ok_ms", "ok_rps", "drop_pct")
KEY = ("backend", "size", "op", "concurrency")


def main():
    root = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parent.parent
    with open(root / "matrix" / "runs.csv", newline="", encoding="utf-8") as handle:
        rows = [row for row in csv.DictReader(handle) if row["status"] == "ok"]
    cells = {}
    for row in rows:
        cells.setdefault(tuple(row[k] for k in KEY), {})[int(row["run"])] = row
    runs = sorted({run for by_run in cells.values() for run in by_run})
    header = list(KEY) + ["max_vus", "runs_ok"]
    for metric in METRICS:
        header += [f"{metric}_run{run}" for run in runs] + [f"{metric}_mean_of_per_run_values"]
    out = root / "matrix" / "cells-by-repetition.csv"
    with open(out, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        order = sorted(cells, key=lambda k: (k[0], int(k[1]), k[2], int(k[3])))
        for key in order:
            by_run = cells[key]
            max_vus = sorted({row["max_vus"] for row in by_run.values()})
            line = list(key) + ["/".join(max_vus), len(by_run)]
            for metric in METRICS:
                line += [by_run[run][metric] if run in by_run else "" for run in runs]
                line.append(repr(statistics.mean(float(row[metric]) for row in by_run.values())))
            writer.writerow(line)
    print(f"wrote {out}: {len(order)} cells, runs {runs}")


if __name__ == "__main__":
    main()
