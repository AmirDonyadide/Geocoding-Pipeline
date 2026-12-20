# Runbooks

Start with the [main quickstart](../../README.md#offline-quickstart) to run
four invented source files through cleaning, simulated retrieval, scoring
and matching. It needs the documented Mac runtime and makes no service calls.
The [handover](../../HANDOVER.md) records accepted work and remaining work.

## Choose a workflow

| Goal | Guide | Scope |
|---|---|---|
| Prepare for the next authorized site phase | [P01–P06](PRE_GOETHE_HANDOFF.md) | Evaluation, references, reviewer materials, execution differences and source review |
| Interpret the example as a colleague | [Delivery dictionary](../DELIVERY_DICTIONARY.md) | Per-file keys, units, statuses, joins and coordinate restrictions |
| Check what the Mac verified before Goethe returns | [M01–M06](MAC_OFFLINE_READINESS.md) | Through-copy timings, calibration continuation, scoring and recovery checks |
| Compare pipeline speed before and after Goethe returns | [Performance checklist](PIPELINE_SPEED_CHECKLIST_EN.md) | [Local measurements](../../reports/OFFLINE_SPEED_REVIEW.md), [quality limits and operator worksheet](SPEED_CAPACITY_REVIEW.md) |
| Track readiness for the full production run | [Production checklist](PRODUCTION_READINESS_CHECKLIST.md) | Stage 12B throughput, qualification, evaluation, pilots and release |
| Prepare the full production run and verify delivery | [Production plan](PRODUCTION_EXECUTION_PLAN.md) | Decision record, stage dependencies, monitoring, recovery and synthetic file coverage |
| Rehearse the operator workflow before server access | [Package 4](OPERATOR_REHEARSAL.md) | Three verified synthetic publications, safe refusal after uncertain delivery and inactive Stage 12B commands |
| Inspect files, candidates, decisions or recovery | [Per-file delivery](PER_FILE_DELIVERY.md) | Current synthetic example, output dictionary and experimental suggestions |
| Prepare a future real-data validation | [DEVELOPMENT feasibility](DEVELOPMENT_FEASIBILITY.md) | Input lineage, untouched groups, blinded review and denominators |
| Compare fixed Stage 2 and 3 review artifacts | [Controlled comparison](DEVELOPMENT_REVIEW.md) | Authorized 500-row DEVELOPMENT review only |
| Review both evaluation stages before looking at outcomes | [Joint protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md) | Proposed primary query, prior exposure, group reserve, independent judgments and measures |
| Rehearse address and position review | [Blinded Stage 14 forms](../stages/stage14/OFFLINE_REVIEW.md) | Synthetic originals, two reviewers, adjudication and precision bounds |
| Explore geographic precision and abstention | [Geographic walkthrough](STAGE12_14_GEOGRAPHY.md) | Invented geographic controls and small fixed examples |
| Reproduce the original DEVELOPMENT-shaped integration | [Stage 12–14 replay](STAGE12_14_OFFLINE.md) | Requires the original private synthetic publications and pinned producer |
| Exercise calibration reuse and direct retrieval | [Stage 12 local run](STAGE12_LOCAL.md) | Synthetic C=5, T=12 and fixture N only |
| Inspect the completed two-file pilot | [Colleague pilot handoff](../V0_1_COLLEAGUE_HANDOFF.md) | Authorized read-only access to 148,582 cleaned rows and planned requests |
| Understand the pilot's source format and recovery | [Source-file delivery](../V0_1_SOURCE_FILE_DELIVERY.md) | Small synthetic examples and the bounded real-input contract |
| Trace earlier pilot submissions | [Pilot execution record](../V0_1_OFFLINE_PILOT.md) | Historical selection, launch and verification details |
| Follow capture, replay or four-request preflight | [Response adapter](../V0_1_RESPONSE_ADAPTER.md) | Synthetic demonstration and inactive real-service paths |

Synthetic examples use different populations and contracts. Keep each run's
revision, manifest and independently retained digest together. Use the guide
for that run when reopening it.

## Operator references

Stage 12A is accepted. These records describe later consumer designs and
qualification checkpoints. They grant no new allocation or data access.

| Topic | Reference |
|---|---|
| Reuse the accepted publication and its owner decision | [12A successor evidence](STAGE12A_HANDOFF_SUCCESSOR.md) |
| Understand the first catalogue verification rehearsal | [12B catalogue readiness](STAGE12B_OFFLINE_CATALOGUE_READINESS.md) |
| Inspect the separately versioned catalogue command | [12B verify-catalog v1](STAGE12B_VERIFY_CATALOG_V1.md) |
| Plan against the accepted catalogue | [Staged offline planning and legacy v1](STAGE12B_REGISTERED_PLAN_V1.md) |
| Prepare Stage 12B commands, costs and recovery checks | [Operator template and local verification](STAGE12B_OPERATOR.md) |
| Interpret candidate availability, repeat and tail evidence | [Descriptive calibration report](STAGE12B_CALIBRATION_REPORT.md) |
| Plan the 100,000, 1 million and optional 5 million row pilots | [Pilot scope, monitoring and recovery](STAGE12_PILOT_PLAN.md) |
| Compare worker layouts and estimate one retrieval pass | [Parallel benchmark plan and runtime scenarios](STAGE12_RUNTIME_SCENARIOS.md) |
| Review DEVELOPMENT request sharing and evaluation groups | [Offline workload rehearsal](STAGE12_WORKLOAD_REHEARSAL.md) |
| Check the Stage 12B source revision and outstanding site evidence | [Release candidate](STAGE12B_RELEASE_CANDIDATE.md) |
| Find later native B and POST_B release boundaries | [Stage 12B native boundary](../stages/STAGE12B_NATIVE_BOUNDARY.md) |
| Locate batch assets and the inactive Linux trial | [Goethe execution assets](../../cluster/goethe_nhr/README.md) |

For a future authorized job, follow the [execution guide](../EXECUTION.md)
and [submission and return rules](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
