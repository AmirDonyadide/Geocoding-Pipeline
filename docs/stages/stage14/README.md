# Stage 14 · Geocoding the supplied address

**Effective scope, 18 December 2026.** The owner accepts company existence, address existence and the association between them as input assumptions. The pipeline cleans and geocodes the supplied address. It makes no determination about who is present or active there. This scope applies to the whole project, including the per-file workflow.

The owner [adopted S14.2 prospectively](S14_2_ADOPTION_V1.md) for subsequent bounded offline work under D094. It supersedes the earlier S14.1 draft. Do not use the former proposal or its adoption text for future work.

| Question | Where to look |
|---|---|
| Which location does this address identify? | [Decision rules](STAGE14_SCIENTIFIC_DESIGN.md) |
| What goes into each output record? | [Output contract](STAGE14_OUTPUT_CONTRACT.md) |
| Which upstream evidence is available? | [Stage 12 and 13 interface](UPSTREAM_COMPATIBILITY.md) |
| What should happen on specific inputs? | [49 examples and six paired checks](STAGE14_ACCEPTANCE_CASES.md) |
| How do we measure address and coordinate quality? | [Validation plan](STAGE14_VALIDATION_PLAN.md) |
| What was reviewed? | [Independent scope review](INDEPENDENT_DESIGN_REVIEW.md) |

A registered office and a branch at the same supplied address get the same geographic result given the same geographic evidence. A literal PO box alone supplies no street number. A matched street number alone cannot justify a rooftop coordinate. Keep source records and the raw geocoder result traceable even when fine-scale point use is withheld.
