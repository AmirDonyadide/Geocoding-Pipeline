# DEVELOPMENT workflow

For current status see [DEVELOPMENT progress](DEVELOPMENT_PROGRESS.md).
Jump to [batch jobs](#goethe-nhr-batch-jobs),
[local tools](#local-development-tools) or [Git workflow](#repository-workflow).

## One scientific stage at a time

The project maintains one active scientific stage workflow at a time. A later
stage does not begin merely because an earlier run completed or an empirical
report exists. Each stage stops at an explicit review and acceptance gate.

Within an authorized task, finish the change, focused tests, independent
review, repairs and verification together. A pending job or decision blocks
only the work that depends on it. For example, a teammate can write tests
with invented records or update a runbook while the team waits. Keep
separate writers for separate files and preserve the submitted revision.
Do not treat an expected result as evidence, open a new scientific stage
or expand the approved data, execution, spending or release scope.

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

DEVELOPMENT acceptance covers Stages 0–11 and the
[Stage 12A catalogue and lineage](../reports/README.md#engineering-checkpoints).
Later retrieval and evaluation require separate decisions.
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

For local work, use one line in the existing handoff format. Substitute the
actual reviewed revision for `<SHA>`.

> Local work only. No cluster action. Batch reference at `<SHA>` in
> `docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs`.

For any handoff involving batch preparation, submission, monitoring,
verification or recovery, include the full instructions below. This includes
mixed tasks. In either case, keep any active job's sanitized receipt and the
existing prompt schema. These rules apply to manual and automated handoffs.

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

## Local development tools

[AGENTS.md](../AGENTS.md#local-tools-for-planners-and-executors) defines the
policy. The planner identifies the target worktree and directs the executor to
that policy. The executor checks the active root before acting, including
after switching branches or worktrees. Keep relay fields, permissions and
scientific stop points intact. Apply these tools on the development machine.
Keep batch scripts, cluster dependencies and original receipts independent.
These tools grant no data access or execution authority.

Include this instruction in every Planner → Executor implementation prompt
and in any automation that constructs one, preserving the existing format.

> Follow the target worktree's AGENTS.md and local development workflow.
> Verify Serena for coding, use Graphify for cross-module impact and refresh
> after code changes, and use RTK once for supported routine output. Preserve
> original evidence, all tests, independent review and stop gates. Report
> material fallbacks briefly.

### Codex profiles

Check the active `CODEX_HOME` in each client. Skills, global instructions,
hooks and trust can differ between clients. Start a fresh session after
setup. Keep existing sessions and scheduled jobs running.

### Symbols and impact

1. **Serena**. At the start of coding, use the configured Codex MCP server's
   initial instructions and verify its active project. Activate the absolute
   checkout path if necessary. Find the symbol, read only the required bodies
   and references, and use precise edits or reference-aware refactoring.
   In a trusted checkout, the optional local file `.codex/config.toml`
   can register one stdio server named `serena` with `--project-from-cwd`.
   Confirm it with `codex mcp get serena` and a symbol lookup such as
   `require_goethe_nhr_slurm` in `src/safe_geocoding_pipeline/execution_policy.py`.
   Serena 2.1.0 may expose `s.lsp.find_symbol` through `serena_repl`.
   Keep Git ignores enabled and scope lookups to approved code.
2. **Graphify**. From the checkout root, use the existing graph for structural
   questions. Prefer `graphify importers MODULE`, `graphify affected SYMBOL`
   or a small `graphify query "topic" --budget 400`. Check the original source
   for ambiguous, dynamic or missing edges and excluded paths such as
   `review/` and `cluster/`. Graphs are local to each worktree. Check that
   Graphify appears once in the client's skills and is available on PATH.
   The project scope below takes precedence over general skill defaults.

### Local code graph

Review new paths, including untracked code, against
[.graphifyignore](../.graphifyignore) before indexing. Only source under
`src/`, `scripts/` and `tests/` is eligible. Keep credentials, fixtures,
datasets, logs, generated artifacts and protected values out. Never use
generic skill ingestion, semantic indexing, external backends or uploads.

From the root, run the [refresh helper](../scripts/refresh_code_graph.py)
once for a missing graph, after relevant edits or branch switches, or when
freshness is uncertain. Reuse a current graph for subsequent queries.

```sh
python3 scripts/refresh_code_graph.py
graphify affected execution_policy.py --depth 1
```

With Graphify 0.9.130 the helper uses local AST extraction
(`extract . --code-only --no-cluster --max-workers 2`) and then incremental
`update . --no-cluster`. It checks for linked code, files over 1 MiB and
nested ignore overrides before invoking Graphify. On failure, review scope
and use original code until resolved. Never force a rebuild to silence a
warning. Keep `graphify-out/` and `.serena/` out of Git. Avoid extra hooks
or watchers.

### Terminal output and evidence

Use the single global Codex RTK hook for supported local Git, test, build and
log summaries. Check registration with `rtk init -g --codex --show` and
the rewrite rule with `rtk hook check --agent codex git status --short`.
Neither proves live interception. Check the single Bash PreToolUse entry
`rtk hook codex` under `/hooks` in each client. Only the user should approve
hook trust. Never bypass it or change permission modes. Compare a
plain `git status --short --branch` with `rtk git status --short --branch`
and `rtk bypass git status --short --branch` in the active client. If the
client returns native output (for example via a direct `exec_command`
surface), invoke RTK explicitly once, e.g. `rtk git diff --stat`. Do not
pipe an already condensed result through a second filter.

For original evidence, capture the native output and exit status at the
source before summarizing. Use `rtk bypass` for unfiltered, non-sensitive
diagnostics. Keep credentials, protected payloads and private logs out of
RTK tracking, graphs, agent context and Git. Reviewers verify the originals
in their approved environment. A filter cache is never an audit record.

Use `rtk gain --project --format json` for aggregate filter estimates where
available. Compare like-for-like work using client-reported input, cached
input and output tokens, elapsed time, repeated calls, test results and task
completion when available. Cached input is a subset of input. Report missing
measurements as unknown. Keep tool estimates separate from session usage.

### Conditional offline tests on macOS

Use `python -m pytest -rs` to see the reason for each skip. Set fixture
variables only for the relevant test process. Keep historical artifacts and
test outputs outside Git in a private directory.

- **Stage 10** uses `STAGE10_TEST_RUNTIME_ROOT` for the verified public ICU
  build. Its Python, native libraries and producer identities must match.
- **Stage 12 handoff** requires the original Q2, selection or FAIR records
  named by each test. When the checkout has moved on, set
  `STAGE12_HANDOFF_RETAINED_CONSUMERS` to a directory containing
  `<expected SHA-256>/<repository-relative path>` for each frozen consumer.
  Export the original bytes with `git show <revision>:<path>`. The tests
  verify the digest before using the file as fixture data. Keep changed
  consumers under test on the current checkout.
- **Connected startup** uses the explicitly selected test fixture and
  historical selection. Run from the project virtual environment. Both
  children load installed dependencies without editable path hooks. Record
  a simulated calendar separately from a wall-clock run. An expired
  selection cannot confer current authority.
- **Process tests** require their own local setup. The spacing case waits
  120 seconds, the Mac shell cases use precharged test shims, and the AP13
  child deliberately terminates its interpreter. Run AP13 only through its
  bounded crash controller and verify each retained prefix independently.

## Repository workflow

The canonical development branch is `main`. See the [revision guide](DEVELOPMENT_PROGRESS.md#working-branches).
Before any push, compare the complete outgoing history with the public remote.
Publishing internal commits requires explicit approval. Keep private review
packages and controlled inputs outside Git. Source publication does not grant
permission to run jobs, contact services or distribute research results.

Temporary scientific stage and independent-review branches or worktrees
are allowed while a stage is active. After independent acceptance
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
