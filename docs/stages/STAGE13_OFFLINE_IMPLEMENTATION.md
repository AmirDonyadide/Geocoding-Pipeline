# Stage 13 bounded offline implementation

## Adoption

The project owner adopted the independently reviewed
[Stage 13 scoring contract](STAGE13_SCORING_CONTRACT.md) at SHA-256
`cd1af51239528373ab724404ad8a572b3c1ebf2f1ccec877b80dac0f3f660a94`
for work from delivery baseline `8356d0256dfe0080a8e312f6355464668f4411d8`.

> I adopt the independently reviewed Stage 13 scoring contract with SHA-256 cd1af51239528373ab724404ad8a572b3c1ebf2f1ccec877b80dac0f3f660a94. I authorize bounded offline implementation, synthetic verification, independent implementation review, and in-scope repairs. The scoring weights remain provisional. Real-data evaluation, scientific acceptance, and Stage 14 decisions require separate approval.

The checked-in document preserves the exact adopted bytes. Its relative receipt
locator refers to the original controlled evidence folder. The scorer implements
the bounded synthetic v0.1 capture path. Admission of accepted DEVELOPMENT
artifacts and upstream Stage 8–11 evidence for real evaluation requires separate
integration and validation. Synthetic typed anchors, parser evidence, and
reference witnesses exercise the same scoring rules with scoped fixture
provenance. Authority for a real comparison cannot come from a fixture sidecar.

## Run the worked example

From the checkout with the repository dependencies available:

```sh
PYTHONPATH=src python -m safe_geocoding_pipeline.scoring_v01 demo \
  --run-dir "$(mktemp -d)/stage13-example"
```

The example writes a Stage 12 capture using an in-process fixture transport and
then scores the closed capture with the read-only reader. The output shows Pelias
rank 2 at Stage 13 position 1 with 16 exact points. It matches country (2),
postcode (3), locality (2), street (4), and house number (5). Pelias rank 1
matches only country, postcode, and locality for 7 points. Its higher original
confidence has no weight. The separate no-query row remains present.

The reported `stage13/manifest.json` contains part paths, digests and row counts.
Open the Parquet parts with PyArrow or DuckDB to inspect these relations:

| Relation | Trace |
| --- | --- |
| `score_row` | Full source key, original and response row-part pointers, original outcome and link-status counts |
| `score_request_link` | Source, representation, semantic request, execution if selected, response digest, and link status |
| `score_candidate` | Stage 13 position, original Stage 12 candidate and rank, score tuple, tie group, capture receipt pointer |
| `score_candidate_link` | Every source/representation link for the retained execution and original rank |
| `score_evidence` | Field states, original anchor pointers, comparison rules, point contributions and witness dispositions |
| `score_convergence` | Candidate membership, eligible request pairs, and the awarded bit |

For a separate synthetic capture, the `score` subcommand requires the existing
offline and Stage 12 directories, independently expected manifest SHA-256
digests, the expected Stage 12 `campaign/closure.json` SHA-256, and a fresh output
directory. `score --help` shows flags. This reader admits the closed synthetic
capture format. Capture replay and real Stage 12 formats remain outside this
entry point. A typed fixture sidecar is optional and requires its own expected
digest and exact source-row binding. It must certify the original footprints
before any convergence credit. If the same semantic request occurs in both
representations, the certified field set must cover their union.

The output manifest is committed last, after Parquet readback and reconciliation.
It binds the original and response parts, candidate projection, campaign
closure, and fixture evidence. A failed output without its manifest is
uncommitted. A separate fresh run directory allows inspection without changing
either input. The original Stage 12 candidate coordinates are retained as
candidate evidence. Final match, granularity and abstention belong to Stage 14.

## Verification

All six adopted acceptance cases passed. The focused run passed 104 tests,
including 21 Stage 13 tests and the existing synthetic Stage 12 capture,
delivery, contract and recovery tests. The independent re-review passed
83 focused tests and closed the material findings on full source occurrence
keys, source conflicts, typed convergence, independent evidence, and captured
response closure and part bindings. Ruff and scoped mypy checks passed.

## DEVELOPMENT-shaped input preparation

The [synthetic B2 input boundary](STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md) exercises the
scientific publication and upstream readers separately from this v0.1 demo.

## Paired offline evaluation

The [synthetic paired evaluator](STAGE13_OFFLINE_EVALUATION.md) compares stored
Pelias and Stage 13 ranks using separately supplied relevance labels.

## Remaining scientific gates

Real Stage 12 retrieval requires the reviewed service-view/profile evidence
and authorized workload/profile bindings. Live dispatch also requires
transfer/logging permission, exact-workload authority, a window, and closure.
The four-request observational pilot is separate from DEVELOPMENT calibration
at C, the deeper audit at T, and selection and acceptance of N.

Stage 13 scientific evaluation requires the accepted Stage 12 DEVELOPMENT
projection at operational N, accepted source/representation/request lineage and
typed evidence bindings, independently adjudicated DEVELOPMENT labels, and
a predeclared analysis of calibration, ablations, and bias. The synthetic
results establish offline behavior. The colleague release remains open.
