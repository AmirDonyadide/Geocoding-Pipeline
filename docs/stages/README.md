# Stage records

Use this directory to find a scientific contract, implementation record or
acceptance decision. For the current status of the whole pipeline, start with
the [handover](../../HANDOVER.md#stage-checklist). For the runnable example,
use the [repository quickstart](../../README.md#offline-quickstart).

| What you need | Start here |
|---|---|
| Understand the scientific sequence | [Pipeline specification](../PIPELINE.md) |
| Find the record for a particular stage | [Complete reference directory](REFERENCE_INDEX.md) |
| Trace accepted DEVELOPMENT results through Stage 11 | [Acceptance reports](../../reports/development/README.md) |
| Review Stage 12A catalogue acceptance and lineage | [Catalogue record](STAGE12A_POPULATION_CATALOG_LINEAGE.md) and [accepted outcome](../../reports/README.md#engineering-checkpoints) |
| Understand retrieval depth and the eventual choice of N | [Stage 12 calibration and deeper-tail design](STAGE12_DEVELOPMENT_CALIBRATION.md) |
| Understand candidate scores and ranking | [Stage 13 implementation](STAGE13_OFFLINE_IMPLEMENTATION.md) and [scoring contract](STAGE13_SCORING_CONTRACT.md) |
| Understand final matching, precision and abstention | [Stage 14 guide](stage14/README.md) |

## Reading frozen records

**DEVELOPMENT Stages 0–11 and Stage 12A catalogue and lineage are accepted.**
Later Stage 12 retrieval and Stage 13–14 scientific validation remain open.
The [progress record](../DEVELOPMENT_PROGRESS.md) distinguishes these results
from the separate production population and synthetic demonstrations.

Read a document's date and scope before applying its status or instructions.
Designs and candidate reports retain the wording approved or observed at that
checkpoint. A statement such as “not implemented” in a frozen design can
coexist with a later accepted implementation. Follow the separate acceptance
record to establish the outcome. A synthetic test result establishes only the
software behavior exercised by that test.

The [reference directory](REFERENCE_INDEX.md) groups current entry points,
frozen contracts and the diagnostic or rejected-candidate history. Their
existing paths are retained for hashes, code references and earlier reviews.
Detailed job IDs and digests belong in those records rather than this index.

[Decision D094](../DECISIONS.md#d094--geocode-the-supplied-address) applies
throughout. The pipeline geocodes the supplied address. Company metadata is
retained for lineage and cannot determine the geographic result. Stage 14's
[S14.2 adoption](stage14/S14_2_ADOPTION_V1.md) supersedes S14.1.
