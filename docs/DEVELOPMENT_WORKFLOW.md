# DEVELOPMENT workflow

## One scientific stage at a time

The project maintains one active scientific stage workflow at a time. A later
stage does not begin merely because an earlier run completed or an empirical
report exists. Each stage stops at an explicit review and acceptance gate.

```text
design
  -> design review and explicit approval
  -> implementation
  -> synthetic/unit tests
  -> full 35,000-row DEVELOPMENT execution
  -> aggregate scientific evaluation
  -> stage-specific review (fixed-500 where required)
  -> independent review
  -> accept and freeze
  -> stop
```

Stages 0–11 are accepted on DEVELOPMENT under their stage-specific review gates.
Stage 9's frozen aggregate/public/synthetic review required no protected human
address inspection; its acceptance does not authorize such inspection or a rerun.
Rejected scientific candidates and review-harness failures remain distinct in
the [stage reports](../reports/development/README.md). Acceptance never relabels
an earlier failure.

## Design and implementation

A stage design defines input binding, output schema, scientific transformations
and non-goals, identity/provenance behavior, failure semantics, libraries and
reference versions, privacy boundary, expected evidence, and the stop gate.
Implementation begins only after explicit approval of that design.

Synthetic tests exercise both ordinary behavior and high-risk boundaries such
as malformed input, identity mismatch, Unicode behavior, huge values,
permission failures, path rejection, atomic publication, and HOLDOUT guards.
Synthetic success is necessary but not sufficient for scientific acceptance.

## DEVELOPMENT evaluation

Every address-changing stage is evaluated on all 35,000 protected DEVELOPMENT
rows. Quantitative evidence includes exact input/output counts, incoming-field
preservation, identity equality, derived-value distributions, reason/evidence
counts, fingerprints, and resource observations appropriate to the stage.

The same deterministic 500 DEVELOPMENT identities support before/after review.
Address-changing stages use a qualitative surface to detect changes aggregates
can hide. A non-mutating identity/map stage such as Stage 6 may instead use
machine-verifiable exactness over the frozen identities. Neither approach
replaces full-DEVELOPMENT evaluation. Review uses `stable_source_row_id_v1` and
immutable stage-specific artifacts.

Only allowlisted aggregate reports may be committed to Git. Row-level values,
stable identities, source filenames, and free-text examples remain protected.

## Independent review and freeze

Independent review binds the exact implementation commit and immutable run
artifacts, reproduces critical counts/fingerprints, uses the stage-authorized
review surface in the controlled environment, and returns an explicit decision.
Protected human inspection is not implied for evidence-only stages.
Acceptance freezes the contract, evidence, implementation lineage, and run
identity. It does not authorize production execution or the next stage.

## Rejected candidates

Rejection preserves the candidate and evidence:

```text
preserve candidate and run
  -> identify the narrow failure
  -> approve a minimal fix scope
  -> create a new immutable implementation/run
  -> repeat evaluation and independent review
```

Rejected output is never overwritten or relabeled as accepted. Stage 3 v1 is
the current example: its scientific output was retained, the production-
scalability/reporting implementation was repaired in v2, exact v1/v2
scientific equality was proved, and v2 received a new independent review.

## HOLDOUT

The 15,000-row HOLDOUT remains sealed while the governing compact pipeline,
including retrieval, scoring and granularity rules, is designed, tuned and
frozen. D092 reconciles legacy Stage 19 numbering without opening HOLDOUT.
It is used once only under a separately approved final-evaluation
protocol. No stage workflow may inspect HOLDOUT for debugging, examples,
documentation, profiling, review selection, or threshold tuning.

## Goethe-NHR batch jobs

Include the following instructions in every planner handoff, including automated
prompts. Use the existing prompt format and append any active job's sanitized
receipt.

> Keep one scientific stage workflow active at a time. For each reviewed and
> authorized Goethe-NHR job, run `sbatch` once without `--wait`. If submission
> is uncertain, reconcile the original attempt before considering a replacement.
>
> After submission, record the Slurm job ID, last verified state, exact pushed
> Git SHA, expected output location and next verification step. Keep protected
> details in the approved environment and report only a sanitized receipt.
>
> If the job is `PENDING` or `RUNNING` and only waiting remains, leave it in place,
> report the receipt and end the turn. Do not poll, hold the chat open or schedule
> follow-up checks unless Amir explicitly requests monitoring.
>
> When Amir returns or provides a Slurm notification, check the current scheduler
> state once for the same job ID. If still active, update the receipt and apply
> the same stop rule. If finished, verify the final Slurm state, exit code and
> expected outputs before reporting the outcome. Preserve all authorization and
> scientific review gates.

A missing queue entry or a notification alone cannot establish success. Record
any gaps in accounting or output verification as unresolved. Reuse verified
immutable artifacts. Preserve failed attempts, logs and partial run directories.
A replacement requires a documented reason, a new explicit run identity and
the applicable review and authorization.

## Production separation

DEVELOPMENT acceptance and production execution are different decisions.
Production Stage 0 and Stage 1 are accepted for the 1,411-file population.
Production Stage 2 onward has not started. Before production Stage 2 can
run, its exact launcher, commit, population binding, resources, output paths,
and validation plan require separate review and authorization.

## Repository workflow

Use the [branch guide](DEVELOPMENT_PROGRESS.md#working-branches) to locate
work in progress. For reproduction, use the exact recorded commit or tag.
A documentation update or a branch merge does not confer scientific acceptance.

The shared canonical branch is `main`, and it is the only persistent
development branch. Temporary scientific stage and independent-review branches
or worktrees are allowed while a stage is active. After independent acceptance
and successful integration, those temporary branches and worktrees are
removed. An exact independent-review commit that is not reachable from `main`
is preserved with an immutable tag before its branch is deleted.

Work starts from the current remote state and uses professional
scientific/project branch names when a temporary branch is needed. Git history
is never rewritten merely for cleanup. Controlled scientific artifacts are not
deleted as part of branch or worktree cleanup. Before execution or review,
record a clean exact Git SHA. Coherent changes are committed and pushed so that
Goethe can obtain the same code through Git.

Documentation-only maintenance may update navigation and current status, but
must still demonstrate that accepted scientific code, contracts, fingerprints,
HOLDOUT rules, and stage boundaries did not change.
