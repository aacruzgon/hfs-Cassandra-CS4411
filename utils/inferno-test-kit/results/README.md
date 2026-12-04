# Recorded runs

The results JSON of `./run.sh execute`, as `inferno execute --outputter json` writes it: one object per
test, group and suite, with each test's citation (spec sentences, design row, and where the expectation is the design's alone) as its first message and the requests it made.

| File | Server | Tests passed | Run |
| --- | --- | --- | --- |
| `cassandra.json` | `hfs` on the Cassandra backend, one Cassandra 5.0.9 node (`docker/cassandra/docker-compose.yml`, schema from `docs/Cassandra/schema/`) | 43 of 43 | 2026-12-04 04:13 UTC |
| `postgres.json` | `hfs` on the PostgreSQL backend (`docker/postgres/docker-compose.yml`, memory limit lowered to 1 GiB for the Mac's Docker budget) | 24 of 43 | 2026-12-04 04:13 UTC |

Both ran against the same `hfs` binary, `cargo build --release -p helios-hfs --features cassandra,postgres` at
`3681a42c8`, whose `crates/persistence/src/backends/cassandra`, `crates/rest` and `crates/hfs/src` are those of
`69cb6b312`, with FHIR R4, on an Apple-silicon Mac under OrbStack, with Inferno Core 1.4.4.

On PostgreSQL, groups 2 and 3 pass (17 of 17), which checks the kit. Groups 1 and 4 fail where PostgreSQL's
capability set differs from Cassandra's, by design (roadmap Step 8, "Inferno test kit"):

| Test | PostgreSQL answers |
| --- | --- |
| `ct_03_only_token_date_uri` | lists string, reference, quantity, number, composite and special parameters |
| `ct_04_no_text_or_content` | lists `_text` and `_content` |
| `ct_07_no_includes` | lists `searchInclude` and `searchRevInclude` on every type |
| `ct_08_no_modifier_extension` | declares modifiers on its parameters |
| `ct_09_batch_not_transaction` | lists `transaction` and `history-system` |
| `ct_10_no_history` | lists `history-instance` and `history-type` on every type |
| `ct_13_no_conditional` | `conditionalCreate` is true |
| `dr_01` to `dr_11` | 200 with a searchset: it serves string, reference, `_sort`, `_offset`, chains, `_has`, includes, `_text` and `_content` |
| `dr_03_exact` | answers 400 like Cassandra, but `/metadata` declares modifiers on `gender` |
| `dr_12_transaction` | 200 `transaction-response` |

The seven capability-truth tests that pass on both (`ct_01`, `ct_02`, `ct_05`, `ct_06`, `ct_11`, `ct_12`,
`ct_14`) check what the two backends share: the statement itself, `search-type`, `_list`, `_in` only from R5,
`vread` with `readHistory` and `versioning`, Patient's interactions, and Patient's token, date and URI parameters.
