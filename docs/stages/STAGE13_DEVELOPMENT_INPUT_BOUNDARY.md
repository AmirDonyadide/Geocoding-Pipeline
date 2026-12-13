# Stage 12 to Stage 13 DEVELOPMENT input boundary

The synthetic-only Python entry point is
`scoring_v01.development.score_development_fixture`. It connects the
existing scientific B2 readers to the adopted Stage 13 policy. The bounded
v0.1 scorer and the separate four-request observational pilot retain their
own input formats and bindings. The entry point requires a synthetic B2
final-role publication, an independently expected N-decision digest, and the
same catalog and upstream evidence chain. A calibration publication is
ineligible even when its result limit equals N.

| Adopted input | Existing source and connection |
| --- | --- |
| Operational policy, projection and raw feature | `s12_b2_publication.validate_terminal` and `scientific_reopen` validate the full publication. `ArtifactReader` supplies original execution, raw-pack locator and strict response projection. The adapter checks the final role, selected N decision and retrieval policy, complete execution membership against the catalog, and the original projection ID. It preserves response digest, feature digest, feature byte offsets and Pelias rank. |
| Source and representation | The guarded `s10_query_input.consume_inputs` path and `LineageProjection` expose the verified Stage 8 source map, occurrence and parser relations. The fixture uses the same registered views in synthetic mode. The source-first join keeps rows with neither representation and links each present occurrence through its exact candidate ID and both Stage 8 ordinals. |
| Families, hypotheses and requests | Stage 11's `Inputs.register` projects the fields required for deduplication. The compact B2 catalog preserves hypothesis/request membership and nullable family edges. The Stage 13 join reopens the original full Stage 10 decision parts with `s10_query_io.validate_relation`, checks each actual family-decision ID, and verifies its hypothesis's canonical intent against Stage 11's semantic request via the B2 catalog. The original Stage 11 manifest binds both relation fingerprints and the Stage 10 input. |
| Evidence | Source attributes come from Stage 8. ISO and geographic-level interpretation use the calibration-bound `LineageProjection`. Unknown or unequal levels do not earn locality or admin credit. Typed Stage 8 parser tokens can be compatible evidence and earn no exact points. The existing Stage 9 capability and witness projection stays visible on its catalog edge. The original Stage 9 evidence rows also retain attempts such as `NOT_FOUND` that provide no witness channel. It does not certify ancestry disjoint from the response provider, so this adapter awards no independence bonus. Stage 10 membership and representation roles alone do not prove disjoint source footprints. The adapter can report agreement and grants no convergence bonus without that proof. |

The B2 reader callback is the existing full scientific reopener. The integration
test builds synthetic Stage 10 relation parts and a Stage 11 publication, runs
the existing B2 fake-transport calibration and final producer, then calls this
Stage 13 entry point on the resulting publication. Fixture N is the value
selected by the existing synthetic test. It has no authority for real retrieval.
Run from the checkout with the repository dependencies available:

```sh
PYTHONPATH=src python -m pytest -q tests/test_stage13_development_handoff.py
```

The Python entry point streams source-scoped results with their original
decision and execution records. The synthetic Stage 11 binding pins the physical source and evidence fixtures. It does not install a new publication format,
launch Stage 12 or expose a real-data scoring command. The adopter of a future
real run must use the existing protected readers and runtime guard, with an
accepted Stage 12 final publication and separately authorized Stage 13
evaluation. Typed references without demonstrated independence and families
without certified disjoint footprints can remain uncredited. Neither is a
condition for building the identity bridge.

## Observed verification

The fixture produced a synthetic `DIRECT_N` publication at fixture N=1 with
eight request executions and eight candidate records. The Stage 13 handoff
checked eight original execution/rank keys across three source rows and
24 Stage 10 family decisions, including the source with no query. It rejected
a calibration-role publication, a mismatched N-decision digest and changed
upstream fixture bytes. The end-to-end fixture and 86 focused regressions
passed. Scoped Ruff and mypy checks passed. Independent review closed the
findings on source ISO authority, interpretation binding, and exact upstream
evidence bytes. No scientific threshold or result limit was selected for real data.
