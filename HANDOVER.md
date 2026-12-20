# Engineering handover

## Read this first · Offline work closed

**Owner decision · 21 December 2026.** MacBook preparation is complete within
the tested scope at `2d6e23eeb9b406a64e3cc0ed1711a76da757017b` on `main`.
Reuse the [A01–A15 performance results](docs/runbooks/PIPELINE_SPEED_CHECKLIST_EN.md#a--before-goethe-returns),
[M01–M06 rehearsals](docs/runbooks/MAC_OFFLINE_READINESS.md),
[P01–P06 handoff](docs/runbooks/PRE_GOETHE_HANDOFF.md) and
[F01–F05 integration checks](docs/runbooks/PRE_GOETHE_HANDOFF.md#f01f05-offline-integration).
Keep Stage 12A accepted and HOLDOUT sealed.

Do not create another offline package or repeat completed checks to fill the
wait. Reopen only the affected work for a documented defect, a changed
dependency or an approved amendment. Optional improvements do not block resumption.
Track pending permissions and scientific decisions at their existing steps.

**Next action · Stage 12B, B01.** Wait for Amir to confirm Goethe availability
and explicitly request a start. Then resume at
[readiness step 2.1](docs/runbooks/PRODUCTION_READINESS_CHECKLIST.md#2-qualify-the-service-and-site).
[B01](docs/runbooks/PIPELINE_SPEED_CHECKLIST_EN.md#b--after-goethe-returns)
is the same site check. Reconcile any existing job receipt first. Verify the
exact pushed revision, current permissions, runtime, storage, clock, isolation
and monitoring without Pelias traffic. Register the published 12A catalogue
read-only under its separate grant. Record verified evidence once in the
readiness checklist. If blocked, record the missing evidence and resume there.

After B01 passes, the next separately authorized step is B02 (2.2), the
synthetic B and POST_B diagnostics. Measure storage and history verification
on Goethe before drawing throughput conclusions. No job, service request,
production run or colleague release is authorized by this handover.

## Inspect the offline candidate

You can [run the example](README.md#offline-quickstart), inspect a ranking
and trace each decision back to its source. Use the
[results guide](docs/INSPECTING_RESULTS.md) to interpret what you see.
There is no scientifically accepted set of geocoded research points yet.

To develop, [build the two environments and run the tests](docs/EXECUTION.md#building-the-environments-on-a-mac).
The [scripts index](scripts/README.md) separates current entry points from
historical Stage 12 diagnostics.

Use the [delivery dictionary](docs/DELIVERY_DICTIONARY.md) to interpret
the example files. Each live release needs its own verified source inventory.

## Stage checklist

The table covers DEVELOPMENT. **Accepted** means the owner accepted that
specific scope after review. **Offline** means the software was exercised
on invented data. See [individual stage results](docs/DEVELOPMENT_PROGRESS.md)
for exact jobs, decisions and [independent reviews](review/README.md).

| Stages | State | Deliverable |
|---|---|---|
| 0–2 · Inventory and ingest | Accepted | Original fields, stable identities and structural checks for every record |
| 3–5 · Clean and reconstruct | Accepted | Audited text changes and separate standard and native addresses |
| 6–8 · Share and parse | Accepted | 69,747 occurrences linked to 51,779 exact candidates, with ordered parser evidence |
| 9 · Check references | Accepted | Scoped geographic evidence, including missing and contradictory information |
| 10–11 · Plan searches | Accepted | 142,677 hypotheses mapped to 105,805 unique requests |
| 12A · Catalogue | Accepted | Reconciled inputs, sealed publication and independent reopening |
| 12B · Retrieve after 12A | Offline | [Planning, calibration and both final retrieval paths](docs/runbooks/STAGE12B_OPERATOR.md) tested synthetically. Live qualification, real depth selection and retrieval remain open. |
| 13 · Score | Offline | Auditable ranking, provisional weights, evaluation with invented labels and [registered scores traced to the original address text](docs/stages/STAGE13_REGISTERED_SCORES.md) |
| 14 · Match | Offline | Resolution, abstention and point checks in [S14.2](docs/stages/stage14/README.md), fed from reopened Stage 13 scores. Real validation remains open. |

[Job `1830962`](reports/README.md#engineering-checkpoints) reconciled the
35,000 DEVELOPMENT rows and 105,805 **planned** requests. The Stage 12A
owner acceptance record has SHA-256
`61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`.

## Which results can I use?

| Evidence | What it establishes |
|---|---|
| [Benchmark V1](docs/BENCHMARK_SAMPLE.md) | 35,000 DEVELOPMENT rows and 15,000 sealed HOLDOUT rows from 1,405 files. HOLDOUT is reserved for separately authorized final evaluation. |
| [Production](docs/REPRODUCIBILITY.md#production-identity) | 1,411 files and 141,048,582 rows. Only inventory and ingestion are accepted. |
| [Two-file pilot](reports/README.md#offline-source-file-pilot) | 148,582 cleaned rows, of which 52,657 had eligible requests. Zero geocoder calls. Keep these totals separate from DEVELOPMENT. |
| [Per-file demonstration](docs/runbooks/PER_FILE_DELIVERY.md) | Synthetic cleaning, request sharing, capture, ranking, matching and recovery. No estimate of real accuracy or throughput. |
| [Retrieval replay](docs/runbooks/STAGE12_14_OFFLINE.md) | Calibration reuse and direct retrieval with different input and publication rules. Its fixtures and the [geography study](docs/runbooks/STAGE12_14_GEOGRAPHY.md) are separate from the per-file example. |

## Shortest route to real work

1. **Operator and release reviewer** — Verify current site access, storage,
   transfer, clock, isolation and withdrawal controls. Register the accepted
   catalogue read-only and bind the exact release and grants. The
   [native B and POST_B diagnostic](docs/stages/STAGE12B_NATIVE_BOUNDARY.md)
   remains unissued. B is a synthetic qualification job. Its dependent
   POST_B job exports the evidence for independent verification. The optional [Linux example](cluster/goethe_nhr/README.md#offline-candidate-trial)
   tests portability only.
2. **Retrieval lead** — Complete separately authorized public qualification.
   Freeze the deployment and operating policy, calibration depth C and deeper
   audit depth T. Confirm permission for protected transfer and service
   logging, then preflight the exact workload. Select N only after reviewing
   [calibration, tail and stability](docs/stages/STAGE12_DEVELOPMENT_CALIBRATION.md).
   If N differs from C, retrieve the complete direct-N workload. Verify the
   original responses, map-back and final reopening.
3. **Data and research leads** — Before tuning, label access or outcome
   inspection, reserve untouched DEVELOPMENT groups and preregister the
   [evaluation](docs/runbooks/DEVELOPMENT_FEASIBILITY.md). Independently
   test the [real scoring input](docs/stages/STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md)
   against the accepted final projection. Compare retrieval availability
   and ranking quality separately using blinded judgments and adjudication.
4. **Geographic reviewers** — Bind parser components to reversible source
   spans. Qualify independent references, method, jurisdiction, vintage
   and positional uncertainty before validating address matches and point
   use. The [scope](docs/DECISIONS.md#d094--geocode-the-supplied-address)
   excludes company-presence checks.
5. **Engineering and owner** — Verify sharing, storage, restart and
   reconciliation at operational scale. Obtain separate decisions for
   scientific acceptance, HOLDOUT, production and any distribution to
   colleagues, including a reduced release.

[Documentation directory](docs/README.md) · [Decision register](docs/DECISIONS.md) · [Execution policy](docs/EXECUTION_POLICY.md)
