# Stage 12 workload and evaluation rehearsal

**20 December 2026 · [Readiness steps 3.1–3.3](PRODUCTION_READINESS_CHECKLIST.md)**

Stage 11 already shares identical semantic requests across DEVELOPMENT.
For a single pass with the same policy and depth, the released counts
bound the extra work of sharing only within each file at **0–66 requests**
over 105,805 globally distinct requests. The exact cross-file count is
unknown. Keep global sharing and complete map-back. Measure production
sharing after its own Stage 11. The sample gives no production rate.

This note uses published aggregate counts and an invented rehearsal.
The evaluation design is a proposal for review. No real group, label,
retrieval depth, query exclusion or approval was created.

## 3.1 Protect the evaluation groups

Follow the [joint proposal](../stages/STAGE13_14_EVALUATION_PROTOCOL.md),
[feasibility protocol](DEVELOPMENT_FEASIBILITY.md) and
[S14.2 validation plan](../stages/stage14/STAGE14_VALIDATION_PLAN.md).
The full coverage ledger includes all 35,000 DEVELOPMENT occurrences.
HOLDOUT stays sealed. Prior to any tuning, label access or outcome-driven
choices, apply the following sequence in a separately authorized environment.

1. Bind the input manifests and the occurrence key of file, logical record
   and stable source ID. Build a label-free linkage inventory including
   file identity, file digest, shared semantic requests, duplicates,
   repeated addresses, established geographic entities and shared control
   or truth ancestry. Include all no-query occurrences. A provider ID alone
   cannot establish a link. Keep company metadata out of the analysis.
2. Record prior exposure by actor, date, scope, reason and evidence. Include
   the fixed 500 diagnostics, upstream inspection or tuning and possible
   overlap with pilots and examples. Record full-frame retrieval design
   exposure. An independent custodian must complete linkage with reused
   positions from the bound, reopened final Stage 12 projection before
   releasing outcomes. Keep any earlier reserved groups intact.
3. Take the transitive closure. Exclude every component containing prior
   or unknown exposure from validation. Unknown linkage blocks a confirmatory
   split. Verify disjointness by independently rebuilding the edges and
   assignments. Leakage, insufficient independent groups or a single
   inseparable component restrict the affected claims to description.
4. Propose a census for workload counts. For judgments, prefer a census
   of untouched validation groups where feasible. Otherwise predeclare
   sampling without replacement within strata and positive inclusion
   probabilities. Balance intact groups on size and prespecified source
   characteristics. Check country, script, role availability, missing
   country and missing postcode. Freeze the actual allocation, strata,
   sample sizes, seed and weighting before opening results. Never move a
   difficult occurrence to improve balance.
5. Keep the key map private. Two independent reviewers assess the supplied
   address against independent, dated geographic evidence in randomized
   presentations without scores, ranks or method outcomes. A third reviewer
   resolves disagreements. Preserve both votes and unresolved judgments.
   Verify reference ancestry separately. Identity, supported resolution and
   positional error require separate evidence and denominators.

**Owner decisions still open.** Approve the linkage and exposure inventory,
balance and power criteria, numerical margins, sampling design, seed,
reference sources, reviewer permissions, uncertainty and disclosure rules.
Seal the approved protocol, inputs, assignment and access history together.
No actual row is certified unexposed by this rehearsal.

## 3.2 Account for shared requests

The [Stage 10 acceptance](../../reports/development/stage10.md#accepted-scientific-results)
confirms identical complete hypothesis relations before and after the
provenance repair. The [earlier coverage tabulation](../stages/STAGE10_DEVELOPMENT_1774362.md)
therefore supplies the source-level counts. The
[Stage 11 owner record](../stages/STAGE11_OWNER_ACCEPTANCE.md),
[convergence table](../../reports/development/stage11.md#complete-development-counts)
and [accepted 12A catalogue](../../reports/README.md#engineering-checkpoints)
supply the request counts.

| Unit | DEVELOPMENT count | Interpretation |
|---|---:|---|
| Source occurrences | 35,000 | 34,155 have hypotheses and 845 have none |
| Query contexts | 69,747 | 68,079 have hypotheses and 1,668 have none |
| Eligible family links | 172,112 | Six family decisions per context, including suppressions in the decision ledger only |
| Hypotheses | 142,677 | 29,435 within-context convergences retain every family link |
| Distinct semantic requests | 105,805 | 36,872 fewer than 142,677 hypotheses, a 25.843% reduction |
| Requests serving several contexts | 36,822 | 36,806 have at least one same-row standard/native pair |
| Requests serving several source rows | 33 | At most 33 requests can cross file boundaries |
| Requests with multiple query families | 31,244 | Family effects overlap and cannot be summed |
| Full text and structured | 81,773 and 24,032 | Disjoint request modes, both retained |

**Bound on file-level duplication.** Let U count semantic requests, P
distinct (occurrence, request) pairs and F distinct (source file, request)
pairs. Each of the 33 multi-source requests contributes at least one
additional pair, so P ≥ 105,805 + 33 = 105,838. Each of the 36,806
distinct requests with a same-row pair collapses at least one hypothesis
link, so P ≤ 142,677 − 36,806 = 105,871. Since U ≤ F ≤ P, the overhead
F − U lies between 0 and 66. Several extra links may belong to one
request. The number of requests spanning files and the number of extra
file-level calls are different quantities.

For an authorized exact count, start with the source population and
left-join the accepted map. Join eligible family memberships on both
hypothesis and context. Count distinct pairs using the complete Stage 11
identity within a fixed execution policy. Count requests whose distinct
file count exceeds one, and sum that file count minus one per request.
Reconcile every map edge and no-query row. Bind separate depth, policy and
execution identities for retries, controls, calibration, tail and direct-N
work. The bound concerns planned semantics only.

### What to measure when Goethe returns

For the [same workload](STAGE12B_OPERATOR.md) the limit of 1,200 requests
per full-C segment gives 88 full segments and one of 205 requests before
any separate audit, repeats or contingencies. This is a count of segments,
not jobs. Do not mix the later direct-N branch with reuse of full-C results.
Measure attempts including retries and controls under one shared limiter.
Report confirmed responses per capture second, then verified source
occurrences per hour through final reopening. Keep queue time separate.

For the later layout comparison, charge a request to one owner and
return its result to every linked occurrence, preserving original file
order. Compare the same workload and pins. Measure outbound attempts,
writer wait, physical storage checks, validation, copying, reopening,
file counts, memory and recovery cost separately. Compare the full set
of occurrence and request links after reopening. A missing link, changed
rank or duplicate dispatch invalidates the comparison. Prioritize testing
the bottlenecks seen in the [local timing report](../../reports/STAGE12B_HISTORY_AND_STORAGE.md).
The small cross-file upper bound alone cannot justify changing global sharing.

## 3.3 Define the query comparison

Apply the [family contract](../stages/STAGE10_QUERY_FAMILIES.md#family-table)
and [paired evaluation proposal](../stages/STAGE13_DEVELOPMENT_PREREGISTRATION.md).
Use the same independently reopened final Stage 12 pool, operational N,
retrieval profile and blinded labels in all arms. Retain the original
execution, feature hash, rank and occurrence links. No additional dispatch
is needed for the planned comparisons.

| Arm | Prespecified comparison |
|---|---|
| Full union | All eligible Q1–Q6 links, the reference for each omission |
| Primary | Standard Q1 if eligible, otherwise native Q2. Freeze before viewing responses. Keep missing, empty and failed primary outcomes distinct |
| Native first | Reverse Q1 and Q2 priority only in the 33,924 both-role rows. Report identical and differing semantics separately |
| Six omissions | Remove one family’s links at a time from the full union. Preserve all remaining owners, including other representations, rows and files |

The counts imply 53 standard-only and 178 native-only eligible rows,
33,924 with both and 845 with neither. An empty or failed primary
never promotes an alternate to primary. Retain rows with no eligible
query throughout. For each omission, count lost row/request pairs,
rows losing the original primary or their last query, and requests
no longer needed anywhere in the fixed frame. Global savings count a
request only when its final owner disappears.

For step 4.3, compare the full and retained sets of (occurrence, execution,
original rank). Count each removed candidate independently judged relevant
once per such key. Report removed candidates with unresolved judgments
separately. A repeated feature at a different rank remains a separate
candidate. Do not equate the candidate count with distinct addresses.

At the row level, a retrieval hit requires at least one candidate
independently judged relevant to that occurrence.
Count an **exclusive gain** when the full union contains a confirmed
hit and the retained pool has none after complete assessment. With no
remaining eligible query, report the structural loss separately. A
confirmed empty result contributes no candidate. Failed, uncertain,
pending, missing, ambiguous or unjudged evidence cannot establish a miss.
Report each state and the unresolved cases where exclusive gain remains
possible. Count a row once even when several ranks provide the same hit.

Report confirmed gains over all validation occurrences, and separately
over occurrences eligible for that family. Show both denominators,
unknowns and bounds including possible gains. For a sample apply the
frozen design weights. Report global request savings for the complete
workload separately from subgroup gains. Avoid ratios with a zero
denominator. For sensitivity, resample entire connected groups jointly
across arms, recompute paired denominators and report dominant-group
and leave-one-group-out influence. Apply the approved simultaneous
uncertainty rule for confirmatory claims across the six comparisons.
Keep ranking on fixed pools and Stage 14 point usability separate.
No pruning follows automatically. A policy change requires an amendment
and impact review.

## Replay the invented example

Use the [local project environment](../EXECUTION.md#running-the-tests).
The [script](../../scripts/stage12_workload_rehearsal.py) accepts no input
files. It prints the DEVELOPMENT arithmetic and synthetic results in
separate sections. It makes no service calls.

```bash
umask 077
PROJ_NETWORK=OFF PYTHONPATH=src:scripts .venv/bin/python -B scripts/stage12_workload_rehearsal.py
PROJ_NETWORK=OFF .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_stage12_workload_rehearsal.py
```

The eight invented occurrences retain one no-query row and a file copy.
Twenty family links cover 12 source/request pairs, 10 file/request
pairs and seven semantic requests. Four requests span rows and three
span files. The reserve rebuilds with reversed input order. Unknown
exposure excludes the connected five-row component. The two identical
files stay together. The example uses seed 23 and one validation group
only to test replay. These choices do not select a real split.

Omitting Q3 costs one occurrence its link to a request that another
occurrence still needs. It saves zero requests. Omitting Q4 removes
two source/request pairs and saves one request. These are accounting
examples without labels. The [tests](../../tests/test_stage12_workload_rehearsal.py)
also check the bounds across all 728 nonempty assignments of two request
IDs or absence to two roles on three rows in two files.

On 20 December 2026 the nine focused test modules passed all 106 cases
in separate processes using the [pinned geographic environment](../EXECUTION.md#running-the-tests).
They covered workload counts, grouping, reserve replay, blinded review,
controlled input refusal, evaluation, comparison and report validation.
Two Python hash seeds produced byte-identical JSON. The bound also
reconciled to the [independent Stage 11 review](../../review/stage11_independent/FINAL_REVIEW.md#upstream-lineage-and-interpretation).
The invented reserve digest was
`41306d7594cbe79abae998dcbaf0704669a24a19e4d4e29274d335d743c980ef`.
