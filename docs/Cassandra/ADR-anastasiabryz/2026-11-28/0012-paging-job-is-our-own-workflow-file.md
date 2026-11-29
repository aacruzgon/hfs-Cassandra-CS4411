# ADR-anastasiabryz-0012: I write the 100,000-resource paging job myself, as a new workflow file for Sam to review; partly supersedes 0008

- **Date:** 2026-11-28
- **Status:** accepted
- **Context:**
    - ADR-anastasiabryz-0008 put the paging half of #129's exit criterion in a report-only CI job started by hand, and said who writes it: "I ask Sam for it, as #129 says: a new job, or a new workflow file, whichever he prefers."
    - On #145 (2026-11-28, 20:43 UTC), Alan asked me to add the CI step for `step6_search_rejections_through_rest` myself rather than ask Sam, so the test and its step land together, keeping the job's rules: a new step name, no new build, no `paths:` filter, no `[skip ci]`, actions pinned by SHA. That is the precedent: whoever writes the test writes its CI, and the workflow's owner reviews it.
    - `fmt-clippy-cassandra.yml` is Sam's and holds four of the five required checks. A dispatch-only job in it would need an `if:` on the event, and dispatching that workflow would re-run every required job.
- **Decision:**
    - I write the job myself, as a new file, `.github/workflows/cassandra-paging-100k.yml` (`dbae62f2a`), and ask Sam to review it instead of writing it. `fmt-clippy-cassandra.yml` is unchanged. The job's steps are 0008's; this entry replaces only 0008's "I ask Sam for it".
    - **Its settings:** `workflow_dispatch` only, with one input, `profile` (`release` by default, as measured, or `debug`); `hfs-cassandra-medium`, since the release build's memory peak isn't measured and it is only shown to fit a 16 GiB laptop; Compose project `hfs-cassandra-paging` and base port 29742 (29742 to 29832 over the slots), with `hfs` on the port above; a fresh target directory per run; 90 minutes.
- **Alternatives considered:**
    - **Sam writes it, as 0008 said.** Lost to Alan's #145 precedent: it waits on Sam's time for a job only my work needs, and he can review a concrete file just as well.
    - **A new job in `fmt-clippy-cassandra.yml`.** Lost: that file is Sam's and holds required checks; a job there runs on every push and pull request unless guarded, and dispatching the workflow re-runs every required job. A new file touches no required check or ruleset.
    - **`hfs-cassandra-light`.** Not chosen yet: nothing shows the release build under 9 GB. The job reports its build's memory peak, so it can move to light after one run.
- **Consequences:**
    - Easier: the job doesn't wait for Sam to write it, and his review is of a file he can run.
    - Harder: I keep the job working. While it runs, it holds `acruzdebian`'s one medium instance, so the clippy pair can queue behind it there (`sam-7900x` also takes medium).
    - GitHub offers a `workflow_dispatch` run only for a workflow file on the default branch, so the job can't run before the file reaches `main`. #129's paging half stays open until it passes there.
    - **To measure:** its time and memory peak on a runner, in release and in debug; then the tier and the default profile.
    - **To update:** `docker/cassandra/README.md`'s "CI host ports" row, to list 29742 and hfs's 29743.
- **AI involvement:** Claude Code (Claude Opus 5.5) wrote the workflow and drafted this entry, checked by YAML parse, `bash -n` and local runs of its shell steps, not on a runner; reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-28.
- **Links:** `dbae62f2a`; #129; #145 (Alan's comment, 2026-11-28 20:43 UTC); ADR-anastasiabryz-0008 (partly superseded); ADR-aacruzgon-0018, 0022, 0023, 0082, 0086; `.github/workflows/benchmark-datasets.yml`, `fmt-clippy-cassandra.yml` (the models); `docs/Cassandra/runs/paging_100k.py`; `docker/cassandra/README.md` "CI host ports".

*Update (2026-11-29): the script moved to .github/scripts/cassandra-paging-100k/paging_100k.py at Alan's request (7251896723).*
