# Inferno test kit for the Cassandra backend

This is roadmap row 8.7 (`docs/Cassandra/development-roadmap.md`, Step 8, "Inferno test kit"): an
[Inferno](https://inferno-framework.github.io/docs/) test kit, a Ruby gem outside the cargo workspace,
that checks an HFS server on the Cassandra backend against what the design says it serves and refuses.
Every test is written from one row of the rejection table in `docs/Cassandra/cassandra-discussion.md`
("Scope: the Cassandra column of the capability matrix").

## How a test cites its grounds

Each test's `description`, in the style of `inferno-framework/us-core-test-kit`'s capability tests, has:

- **Spec**: every FHIR sentence the test relies on, quoted word for word from the page, with its URL and
  anchor (R4, and R5 for `_in`) and its level as the page states it: SHALL, SHOULD, MAY, lower-case
  "should", or "descriptive" for a sentence with no conformance keyword;
- **Design**: the test's row of the rejection table, quoted (`lib/hfs_cassandra_test_kit/rows.rb`);
- **Design, not a spec requirement**: where the expectation comes from the design and not from the spec,
  what the spec does say and how the design departs from it (most of groups 1 and 4: the spec lets a server
  leave these features out, and by default it says servers SHOULD ignore an unsupported search parameter);
- **Inferno**: the Inferno feature the test relies on, where it is not obvious.

The same citation is the test's first message, so it is in the results JSON too. The kit uses Inferno's
FHIR methods (`fhir_get_capability_statement`, `fhir_create`, `fhir_read`, `fhir_vread`, `fhir_update`,
`fhir_delete`, `fhir_transaction`) with `assert_response_status` and `assert_resource_type`, and the generic
`get`, `post` and `put` only where a test must send an exact URL or a header those methods cannot: the
searches (modifiers, repeated keys), `If-Match`, and a create whose body carries a client-chosen id.

## Pins

| What | Pin |
| --- | --- |
| Template | [`inferno-framework/inferno-template`](https://github.com/inferno-framework/inferno-template) at `cfbb19dd799d0e74c9307b016e9d7ef3fa869daf` (2026-09-08, "Update to Inferno Core v1.4.4 (#44)"). The template's only release, v0.0.3 (2022), predates Inferno Core 1.x, so the kit pins the commit. |
| Inferno Core | `inferno_core` 1.4.4 (`Gemfile.lock`, sha256 `3c0af47e…b35d`) |
| Ruby | 3.3.6, in the `ruby:3.3.6` image the `Dockerfile` builds from, pinned by digest (`sha256:347edd0c…13c5`); bundler 4.0.7, the version `Gemfile.lock` was written with, and `bundle install` frozen to the lock |
| UI images | `nginx:1.29.3` (`sha256:2f4e1019…1b51`) and `redis:8.2.3` (`sha256:0908d9af…9619`), pinned by digest in `docker-compose.yml` |

Changed from the template: the example suite is replaced by this kit's suite; the validator
(`hl7_validator_service`) and FHIRPath services are removed from `docker-compose.yml`, since no test calls
profile validation or FHIRPath; every UI service has a memory limit; nginx listens on
`127.0.0.1:${INFERNO_UI_PORT:-4580}` instead of port 80; the template's GitHub workflows, docs folder,
requirements spreadsheet and `execution_scripts/` directory are left out: CI runs the kit with
`./run.sh execute`, not with execution scripts.

## The four groups

| Group | What it checks | Against PostgreSQL |
| --- | --- | --- |
| 1. Capability truth (`ct_*`) | `/metadata` lists only token, date and URI parameters, plus `_list` (and `_in` from R5); no `_text` or `_content`; no `searchInclude` or `searchRevInclude`; no modifier extension; `batch` and not `transaction`; no history interaction; `vread`, `readHistory` and `versioning: versioned` on every type; Patient's CRUD interactions and no conditional create, update or delete | fails by design where PostgreSQL's capability set differs |
| 2. CRUD and versioning (`cv_*`) | create, read, update, vread, `If-Match` mismatch 412, delete then read 410, vread of the deleted version 410, revive, batch | must pass |
| 3. Supported search (`ss_*`) | `_id`, identifier in its four forms, date prefixes, `_lastUpdated`, `_profile` and `_source`, the native sort, keyset paging through `next` links. Not the terminology modifiers (`coverage.md` C8) | must pass |
| 4. Declared rejections (`dr_*`) | string and reference 400, `:exact` 400, `_sort` and `_offset` 400, a chain 400, `_has` with an unserved terminal 400, `_include`, `_revinclude`, `_text` and `_content` 501, a transaction Bundle 501; each with an OperationOutcome and a check that `/metadata` does not list it | fails by design: PostgreSQL serves these |

Groups 1 and 4 agree row by row with `metadata_through_rest` and `step6_search_rejections_through_rest` in
`crates/hfs/tests/cassandra_milestone_a.rs`; a disagreement between the two is a finding.

## Running it

Docker is the only requirement. `./setup.sh` builds the image and prepares the UI's database.

Headless, which is what CI runs (`.github/workflows/inferno-kit.yml`, on GitHub-hosted `ubuntu-24.04`: it
builds `hfs` with the `cassandra` feature, starts one node, runs the kit, fails unless all 43 tests pass, and
uploads the results JSON and the `hfs` log):

```bash
./run.sh execute http://127.0.0.1:58080 results-cassandra.json
```

This runs `inferno execute --suite hfs_cassandra --outputter json` in one container (768 MiB limit) on the
host's network and writes the results JSON. The exit status is `inferno execute`'s: 0 when every test passed,
3 when one failed. Add `-g 1` (or `-g 1 4`, one `-g` followed by every group's short id; `inferno execute --help` gives
`-g, [--groups=one two three]`, and a repeated `-g` keeps only the last) to run only some groups. HFS's `HFS_BASE_URL` must equal the URL
given, because the paging test follows the `next` links HFS builds from it. The kit makes its own resources,
with fresh ids and a fresh `_tag` on each run, so it can run against a server that already holds data; it never
deletes anything but its own resources.

The UI: `./run.sh`, then open `http://localhost:4580`. The UI's containers (Inferno, its worker, Redis and nginx)
are limited to 1.7 GiB together. From inside them, HFS on the host is `http://host.docker.internal:58080`, so
start HFS with `HFS_BASE_URL=http://host.docker.internal:58080` for the paging test to follow its links.
Docker Desktop and OrbStack resolve that name themselves. On Linux Docker Engine, `docker-compose.yml` maps it
to the host's bridge gateway (`host-gateway`, usually `172.17.0.1`), and HFS, which listens on `127.0.0.1` by
default, must also listen there: start it with `HFS_SERVER_HOST=0.0.0.0` (or the gateway's address).

Starting HFS on Cassandra or PostgreSQL is described in `docs/Cassandra/demo/README.md`; this kit uses the same
port, 58080.

## Results

`results/` holds the results JSON of the runs recorded for the report (roadmap section 11): on Cassandra and on
PostgreSQL, with the HFS commit each ran against.
