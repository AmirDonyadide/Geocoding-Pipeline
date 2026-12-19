# Reading a geocoding result

Start with the decision for the source row. Then inspect its evidence.
A result can rank first, suggest a plausible street number and still have
no usable research point.

## One synthetic record

The [mixed example](../README.md#offline-quickstart) runs on four invented
files with 16 rows each. Here is how to read `east.csv`, logical record 1.
The walkthrough works without access to any real addresses.

| Look at | Expected value | Interpretation |
|---|---|---|
| Original Pelias rank | 2 | The simulated provider returned this candidate second. |
| Stage 13 position | 1 | The provisional scoring rules preferred it. This is an ordering, with no calibrated probability. |
| Experimental suggestion | `NUMBERED_ADDRESS` | The scripted components support a number within this candidate pool. |
| Strict Stage 14 decision | `ABSTAINED` | The example lacks independent geographic evidence for a strict match. |
| Research point | Withheld | The raw candidate geometry stays in the restricted audit view. |

For a useful contrast, inspect the same file with `--record 6` and
`--record 7`. Record 6 lacks a country, so no query was eligible. Record 7
had an eligible query that returned no candidates.

## Check the totals

The demonstration above differs from the smaller default example. With
`--workload mixed --rows-per-file 16 --suggestions`, expect 64 source
decisions across four files.

| Unit | Expected result |
|---|---|
| Source decisions | 56 `ABSTAINED`, 4 `NO_QUERY` and 4 `EMPTY` |
| Experimental suggestions | 12 `NUMBERED_ADDRESS`, 24 `STREET` and 28 `WITHHELD` |
| Request sharing | 68 representation links, 15 distinct requests |
| Candidate evidence | 28 returned features, 120 associations to source occurrences |

Each of the first two rows counts the same 64 source records from a
different perspective. Never add those totals together. One request can
serve several records. A successful empty response is distinct from a
pending request, an error or uncertain delivery. Preserve unresolved
attempts and [reconcile before retrying](runbooks/PER_FILE_DELIVERY.md#recovery-and-limits).

## Verify and trace a result

1. **Verify the full run** with the independently saved manifest digest.
   `status` shows progress. `inspect` opens a selected part only.
2. **Locate the occurrence** by filename, one-based logical record number
   and `stable_source_row_id_v1`. Two byte-identical example files share
   stable IDs. Never join these files by provider ID, row order or stable
   ID alone.
3. **Trace the candidate** by execution and original rank within the
   verified projection. Use the manifest's paths, never a directory glob.
   The [output dictionary](runbooks/PER_FILE_DELIVERY.md#reading-the-package)
   maps each Parquet relation to its identity and evidence.
4. **Read resolution and point quality separately.** The
   [seven geographic levels](PIPELINE.md#stage-14--final-match-granularity-and-abstention)
   range from `EXACT_ADDRESS` to `UNRESOLVED`. Even an exact match needs
   separate method, boundary, reuse and uncertainty checks for point use.
   Research export is disabled in this example.

## Historical DEVELOPMENT evidence layers

| Question | Appropriate evidence |
|---|---|
| What changed across the benchmark? | Full 35,000-row DEVELOPMENT evaluation and [stage reports](../reports/development/README.md) |
| What happened to the same examples? | Authorized fixed [500-row review subset](DEVELOPMENT_REPORTING.md) and [Stage 2–3 comparison](runbooks/DEVELOPMENT_REVIEW.md) |
| What can I share with colleagues? | [Sanitized results](../reports/README.md), [generated summaries](../reports/generated/README.md) and fictional examples |
| Where is the final decision? | [Progress by stage](DEVELOPMENT_PROGRESS.md) and [independent reviews](../review/README.md) |

Use stable identities for within-benchmark comparisons. The 500-row subset
supports qualitative inspection. Full population claims require the correct
denominator. For example, Stage 7's 120-case diagnostic and unsuccessful
240-case readiness experiment concern parser behavior, not match accuracy.

## HOLDOUT boundary

The separate 15,000 HOLDOUT rows stay sealed for one explicitly approved
final evaluation after the governing pipeline and its evaluation rules are
frozen. Do not copy, inspect, join, profile or tune on these records.
See [privacy rules](PRIVACY_AND_SECURITY.md#fail-closed-execution).
