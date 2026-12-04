#!/usr/bin/env python3
"""Row 8.6's report: the demonstration script's runs, one per backend.

    summary.py OUT_DIR RUN_DIR...

Reads each RUN_DIR that run-demo.sh wrote (result.json, report.jsonl) and
writes OUT_DIR/demo.md and OUT_DIR/demo.json, for `ci-report.py add`: per
backend, whether the run passed, the five checks of row 8.6, the row counts,
the steps passed and failed, the timings, every failed step, and the slowest
steps. Report only: it exits 0 whatever it finds, and says when a file is
missing. Standard library only.
"""

import json
import sys
from pathlib import Path

CHECKS = [
    ("port_free", "port free before HFS starts (curl exit 7)"),
    ("log_new", "a new HFS log for this run"),
    ("backend_confirmed", "--server-log: backend_confirmed true"),
    ("hfs_alive_at_end", "the HFS started is still running at the end"),
    ("rows", "the backend holds this run's rows"),
]


def mark(value):
    return {True: "yes", False: "**NO**", None: "not reached"}.get(value, str(value))


def read_run(run_dir: Path) -> dict:
    run = {"dir": str(run_dir)}
    try:
        run["result"] = json.loads((run_dir / "result.json").read_text())
    except (OSError, ValueError) as error:
        run["error"] = f"no result.json: {error}"
        return run
    steps, summary = [], None
    try:
        for line in (run_dir / "report.jsonl").read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            if row.get("summary"):
                summary = row
            else:
                steps.append(row)
    except (OSError, ValueError) as error:
        run["report_error"] = str(error)
    run["steps"] = steps
    run["summary"] = summary
    return run


def section(run: dict) -> list:
    if "error" in run:
        return [f"### {run['dir']}", "", run["error"], ""]
    result, summary, steps = run["result"], run["summary"] or {}, run["steps"]
    backend = result["backend"]
    rows = result["rows"]
    seconds = result["seconds"]
    lines = [
        f"### {backend}: {'passed' if result['passed'] else '**FAILED**'} (exit {result['status']})",
        "",
        f"Run `{result.get('run_id') or '-'}` on {result['base_url']}. demo.py: "
        f"{summary.get('passed', '-')} of {summary.get('steps', '-')} steps passed, "
        f"{summary.get('failed', '-')} failed (exit {result.get('demo_status')}).",
        "",
        "| Check | Held |",
        "| --- | --- |",
    ]
    lines += [f"| {label} | {mark(result['checks'].get(key))} |" for key, label in CHECKS]
    lines += [
        "",
        "| Tenant | Rows | Expected |",
        "| --- | --- | --- |",
        f"| A | {rows['tenant_a']} | {rows['expected_a']} |",
        f"| B | {rows['tenant_b']} | {rows['expected_b']} |",
        "",
        f"Seconds: database start and schema {seconds.get('database_start')}, "
        f"HFS start and demo.py {seconds.get('hfs_start_and_demo')}, "
        f"demo.py's steps {seconds.get('demo_steps')}.",
        "",
    ]
    failed = [step for step in steps if step.get("result") == "FAIL"]
    if failed:
        lines += ["Failed steps:", "", "| # | Section | Step | Expected | Actual | Problem |",
                  "| --- | --- | --- | --- | --- | --- |"]
        for step in failed:
            problem = "; ".join(step.get("problems") or []).replace("|", "\\|")
            lines.append(f"| {step['seq']} | {step['section']} | {step['name']} | "
                         f"{step['expected']} | {step['actual']} | {problem} |")
        lines.append("")
    timed = sorted((s for s in steps if s.get("method") != "-"),
                   key=lambda s: s.get("elapsed_ms", 0), reverse=True)[:5]
    if timed:
        lines += ["Slowest requests:", "", "| ms | Request |", "| --- | --- |"]
        lines += [f"| {s['elapsed_ms']:.0f} | `{s['method']} {s['target']}` |" for s in timed]
        lines.append("")
    if run.get("report_error"):
        lines += [f"report.jsonl could not be read: {run['report_error']}", ""]
    return lines


def main() -> int:
    if len(sys.argv) < 3:
        print(__doc__, file=sys.stderr)
        return 0
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    runs = [read_run(Path(path)) for path in sys.argv[2:]]
    lines = []
    for run in runs:
        lines += section(run)
    (out / "demo.md").write_text("\n".join(lines) + "\n")
    data = {
        "runs": [
            {
                "dir": run["dir"],
                **({"error": run["error"]} if "error" in run else {}),
                **({"result": run["result"], "summary": run["summary"],
                    "failed_steps": [s for s in run["steps"] if s.get("result") == "FAIL"]}
                   if "result" in run else {}),
            }
            for run in runs
        ],
        "warnings": [
            f"{run['result']['backend']}: the demonstration did not pass"
            for run in runs
            if "result" in run and not run["result"]["passed"]
        ],
    }
    (out / "demo.json").write_text(json.dumps(data, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
