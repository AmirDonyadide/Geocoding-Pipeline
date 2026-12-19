# How an address becomes a geographic decision

Read the [research brief](PROJECT_BRIEF.md) for scope or the
[stage specification](PIPELINE.md) for the full method. This guide follows
one source record and explains where uncertainty enters the process.

## 1. Preserve the supplied record

A quoted CSV field can contain line breaks. A postcode can start with zero.
The provider's `id` can recur. Stages 0–2 identify each logical record and
preserve the [15 original strings](DATA_FLOW.md#raw-source-record), filename,
record number and stable identity. Derived columns make later changes auditable.

## 2. Keep standard and native forms separate

Orbis may supply translated and local-script versions of one address.
Neither is universally preferable. Stages 3–5 repair text, lowercase it and
join nonempty address lines in source order within each representation.
Repeated lines survive. No line number always means “street” or “unit”.
Separate country, city and postcode fields stay available for later use.

If two occurrences have identical candidate text, Stage 6 can share the
parsing work. Both occurrences keep their own source links. For DEVELOPMENT,
[69,747 occurrences mapped to 51,779 candidates](../reports/development/stage06.md).

## 3. Record what the parser and references can establish

| Evidence | What it supports | What to watch for |
|---|---|---|
| [Stage 7](../reports/development/stage07.md) | Ordered libpostal labels and values | Even a warning-free parse can misidentify a boundary. |
| [Stage 8](../reports/development/stage08.md) | Reversible links from parser components to source representations | Component order alone cannot locate a literal span in the original text. |
| [Stage 9](../reports/development/stage09.md#owner-acceptance-and-freeze--2026-09-14) | Checks within the scope of frozen geographic references | Missing coverage leaves the answer unknown. GeoNames cannot establish a contradiction by absence. |

For instance, Stage 9's Q04 conflict rate counts evaluable checks and weights
repeated components. It cannot estimate the share of invalid addresses.
The frozen country rule found no qualifying full subdivision-code witnesses,
so those country assessments remain unresolved.

## 4. Plan searches and retain all source links

Stage 10 proposes alternative queries for each representation. A narrowly
eligible Greek or Cyrillic transliteration adds an alternative while the
original survives. Stage 11 shares a request only when its full search
meaning agrees. Equal text alone is insufficient if the contexts differ.

In DEVELOPMENT, [142,677 hypotheses](../reports/development/stage10.md)
reduced to [105,805 distinct requests](stages/STAGE11_OWNER_ACCEPTANCE.md).
The [accepted Stage 12A catalogue](../reports/README.md#engineering-checkpoints)
links these plans back to the original 35,000 records. A shared response
must ultimately reach every linked occurrence.

## SAFE Pelias role

Stage 10 records intents for `/v1/search` and `/v1/search/structured`.
Stage 12 handles actual requests, attempts, original responses and ranks.
The [retrieval design](stages/STAGE12_PELIAS_TOPN_RETRIEVAL.md) separates
the three depth decisions.

| Symbol | Question |
|---|---|
| C | How many candidates should be requested during full DEVELOPMENT calibration? |
| T | On a predeclared subset, what might a deeper search find beyond C? |
| N | After reviewing those results, how many should the operational retrieval request? |

N remains unselected. The [service rules](PIPELINE.md#current-safe-pelias-boundary)
and [privacy controls](PRIVACY_AND_SECURITY.md#credentials-and-safe-pelias)
apply before any live work.

## 5. Rank candidates, decide resolution and assess coordinates

[Stage 13](stages/STAGE13_OFFLINE_IMPLEMENTATION.md) compares geographic
evidence and contradictions across queries. It preserves the original
provider rank. The weights remain provisional. Independent evaluation must
separate whether the relevant candidate was retrieved from how well it ranked.

[Stage 14](stages/stage14/README.md) decides the finest supported geographic
level or abstains. A separate check determines whether a point is usable.
See the [worked example](INSPECTING_RESULTS.md#one-synthetic-record) for a
candidate that ranks first but supplies no usable coordinate.

[Benchmark populations](BENCHMARK_SAMPLE.md) · [Data model](DATA_FLOW.md) ·
[Runtime dependencies](EXECUTION.md#runtime-and-dependencies) · [Current acceptance](DEVELOPMENT_PROGRESS.md)
