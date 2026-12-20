# Stage 14 · Geocoding the supplied address

Stage 14 chooses a supported geographic match or abstains, records its
resolution, and assesses whether its coordinates support point-level research.
The [offline implementation](../STAGE14_OFFLINE_IMPLEMENTATION.md) exercises
these decisions on synthetic data. Real evaluation remains open.

Under [D094](../../DECISIONS.md#d094--geocode-the-supplied-address), accept the
company, supplied address and their association as given. Only address and
geographic evidence affect the result. Preserve company fields for lineage.

| What you need | Read |
|---|---|
| Try or inspect the implemented decisions | [Implementation and walkthrough](../STAGE14_OFFLINE_IMPLEMENTATION.md) |
| Understand matching, ambiguity and abstention | [Scientific design](STAGE14_SCIENTIFIC_DESIGN.md) |
| Understand output fields and point eligibility | [Output contract](STAGE14_OUTPUT_CONTRACT.md) |
| Check which upstream evidence exists or is missing | [Input map](UPSTREAM_COMPATIBILITY.md) |
| Trace expected decisions for invented inputs | [49 acceptance cases and six paired transformations](STAGE14_ACCEPTANCE_CASES.md) |
| Plan independent address and coordinate evaluation | [Validation plan](STAGE14_VALIDATION_PLAN.md) |
| Rehearse blinded review and check the proposed evaluation | [Review forms](OFFLINE_REVIEW.md) · [Joint protocol](../STAGE13_14_EVALUATION_PROTOCOL.md) |
| Trace the scope correction and design hashes | [Owner scope decision](OWNER_DECISION.md) |
| Confirm adoption for bounded offline work | [S14.2 adoption](S14_2_ADOPTION_V1.md) |
| Inspect the independent design review | [Scope review](INDEPENDENT_DESIGN_REVIEW.md) |

The five design documents retain their original proposal wording and exact
hashes. The separate adoption and implementation records establish the later
bounded scope. S14.2 supersedes S14.1. The implementation record maps all 49
cases and the 18 paired checks, applying six transformations to three cases.

Address identity and coordinate precision are separate decisions. A matched
street number alone cannot justify a rooftop coordinate. Preserve candidates,
source links and reasons when a match or research point is withheld. The
[handover](../../../HANDOVER.md#shortest-route-to-real-work) identifies the real
inputs and evaluation still needed.
