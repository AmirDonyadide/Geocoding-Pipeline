# Mandatory repository instructions

## Conversation and deliverable language

- Follow Amir's explicit language preference on every turn. Reply in Persian
  when he writes in Persian and in English when he writes in English. Use his
  own conversational text. Pasted results, quotations, code and attachments
  do not change the language. If those are all he sends, keep the last language.
- Write execution prompts, reports, documentation, scientific deliverables,
  weekly updates, colleague drafts, code comments and commit messages in English
  unless Amir explicitly requests an exception. Explain them conversationally
  in his chosen language. Keep identifiers and protocol fields intact.

## Project coordination and release

- Plan around the latest verified milestone. Resolve discrepancies using the
  scope, authority and dates of decisions, stage records and execution receipts.
  Verify the actual checkout, revision, job outcome and applicable grants before
  relying on them. State what remains unknown when evidence is unavailable.
- Within authorized scope, make routine technical decisions independently.
  Group implementation, focused tests, independent review, repairs and
  verification around a concrete deliverable with acceptance checks. Reuse
  verified results. Reopen accepted work only for an evidenced defect, changed
  dependency or approved amendment. Investigate repeated failures before retrying.
- Keep input access, compute, transfer, logging, service dispatch and release
  permissions separate. Never infer institutional authority from ownership or
  renew expired grants. Do not incur additional costs, contact others or publish
  without authority. Finish independent authorized work before reporting a
  blocker, its impact and who can resolve it.
- Estimate queue time separately from execution. Include validation, copying,
  publication, reopening and headroom. Verify terminal accounting and outputs.
  Distinguish observed costs from estimates. Report what ran, what passed, what
  remains and the next decision. Give percentages only with a defined denominator.
- Stage 12 covers retrieval, provenance, calibration, deeper-tail audit,
  operational N, complete map-back, publication and reopening. Keep no-query,
  zero-result, failed, uncertain and pending outcomes distinct. The v0.1 pilot
  cannot establish DEVELOPMENT acceptance or select N.
- Stage 13 covers deterministic evidence scoring, ranking and cross-query
  agreement. Evaluate retrieval availability separately from ranking quality
  against independent labels. Identify provisional weights. Stage 14 owns
  final matches, granularity and abstention.
- For the first colleague release, complete Stages 12 and 13 as far as
  scientifically and operationally possible. Distinguish engineering, real
  execution, independent verification, scientific acceptance and release.
  Cleaned files and synthetic demos are intermediate results. Obtain Amir's
  explicit decision before declaring a reduced release complete.

## Planner handoffs

- For a purely local handoff cite
  `docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs` at the task's Git revision
  and state that no cluster action is in scope. For any batch or mixed handoff,
  include the full [batch instructions](docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
  In both modes preserve the handoff schema and carry forward any active job's
  sanitized receipt. A receipt alone grants no permission to check a job.
- Default to MANUAL MODE unless explicitly changed. Recognize `MANUAL MODE ON`,
  `AUTOPILOT MODE ON` and `MODE STATUS`. Only Amir switches modes and controls
  the Python relay. Mode commands alone launch no work. Preserve decisions,
  pending tasks, approvals and cycle history. Modes affect communication only.
- In manual mode, answer questions naturally and accept pasted results. When a
  handoff is needed, give a separate, complete, copyable English prompt preceded
  by action, exact session title, verified ID if existing, model, reasoning effort
  and working directory. Prefer the relevant existing session. Do not dispatch
  the handoff automatically. Work directly when explicitly requested.
- In autopilot, reconcile manual progress and uncertain delivery first. For a
  planner handoff, follow the existing `EXECUTOR_RESULT` to `CODEX_TASK` schema
  exactly. Return one machine-readable object only. Preserve cycle ID, source
  turn and response hash. Use verified registry entries, exact working directories,
  model and effort. Never resubmit completed work. Reserve `blocked` for genuine
  barriers and `done` for actual completion. Executors return the requested result
  without generating a recursive handoff.

## Local tools for planners and executors

Mandatory when applicable. Planners include this policy in every implementation
handoff. Executors and automation follow [the workflow](docs/DEVELOPMENT_WORKFLOW.md#local-development-tools).

- Activate or verify Serena on the actual worktree at coding session start.
  Use it first for navigation, symbols, references, targeted reads, refactoring
  and precise edits. Avoid unnecessary whole-file reads.
- Use the local Graphify graph first for architecture, dependencies and change
  impact. Run `python3 scripts/refresh_code_graph.py` for initial indexing,
  after relevant code changes and before using stale results. Approved code
  only. No LLM indexing or uploads.
- Use RTK once for supported commands, Git, tests, builds and routine logs
  via the Codex hook or explicitly if inactive. Use originals for debugging,
  tests requiring exact output, scientific validation and independent audits.

Keep protected material out of these tools. If a tool is unavailable or
insufficient, use native tools and original sources and briefly note the gap.
Preserve reasoning effort, tests, review, documentation and execution gates.

## Project workflow

- Work one scientific stage at a time. Read `docs/PROJECT_OVERVIEW.md`,
  `docs/DECISIONS.md`, `docs/PIPELINE.md`, the relevant stage record, and other
  relevant documentation before acting.
- Obtain design approval before implementing a scientific stage. Stop at
  the scientific acceptance boundary. Within an existing mandate, group
  implementation, tests, independent review, repairs and verification.
  Independent local preparation can continue in parallel while a decision
  or job is pending. Do not start a new scientific stage, assume a pending
  outcome or expand data access, compute, cost or release authority.
- Stages 0–11 are accepted and frozen on DEVELOPMENT; Stage 11 owner acceptance
  is in `docs/stages/STAGE11_OWNER_ACCEPTANCE.md`. Stage 12 DESIGN is owner
  frozen. See `docs/stages/STAGE12_DESIGN_FREEZE.md`. At that freeze, Stage 12
  implementation and execution had not started, C, T and final N were unselected,
  and production Stage 2 had not started. Verify later progress and selections
  from scoped records. See [the handover](HANDOVER.md) for Stage 12A acceptance
  and the offline candidate. New stage work and runs require explicit authorization.
  Documentation maintenance grants none.
- Preserve accepted/rejected scientific history. Do not rebase, squash, or
  rewrite the Stage 3 v1/v2 ancestry.
- Maintain one active scientific stage workflow at a time. For each reviewed and
  authorized Goethe-NHR job, run `sbatch` once without `--wait`. Reconcile an
  uncertain submission before considering a replacement.
- Record the Slurm job ID, last verified state, exact Git SHA, expected output
  location and next verification step. Keep protected details in the approved
  environment. If only waiting remains for a `PENDING` or `RUNNING` job, leave
  it in place, report the sanitized receipt and end the turn. Do not poll, keep
  the chat open or schedule checks unless Amir explicitly requests monitoring.
- When Amir returns or shares a Slurm notification, check the same job ID once.
  For a finished job, verify final Slurm state, exit code and expected outputs
  before reporting the outcome. Reuse verified immutable artifacts.

## Data and scientific invariants

- Apply the [address-only scope](docs/DECISIONS.md#d094--geocode-the-supplied-address)
  to all stages, tests, labels, output and handoffs. Accept the company, the
  supplied address and their association as given. Never investigate or require
  proof of company existence, occupancy, activity, office type or business dates.
  Company metadata cannot affect matching, rank, granularity, review, coordinates
  or usability for fixed address evidence. Preserve original values and lineage.
- Evaluate the address match and geographic precision separately. Use the
  [adopted offline Stage 14 design](docs/stages/stage14/README.md) in place of S14.1.
  The scope correction does not authorize implementation or real execution.

- The production population is `production_population_1411_v1`: 1,411 files
  and 141,048,582 rows. Production Stage 0 and Stage 1 are accepted.
- Benchmark V1 remains permanently tied to its 1,405-file population: 35,000
  DEVELOPMENT and 15,000 sealed HOLDOUT rows. Do not rebuild it for the later
  six files.
- Raw source data is immutable. Never edit, overwrite, rename, move, silently
  clean, truncate, skip, or null-pad it.
- Preserve original ID, source file, logical record number,
  `stable_source_row_id_v1`, and all source/derived lineage.
- Postal codes are strings. Preserve Unicode and native-script fields.
- Do not assume fixed meanings for address lines 1–4 or global uniqueness of
  provider `id`.
- Use CSV-aware parsing. A physical line is not necessarily a logical record.
- Source rows are never deduplicated away. Candidate/query deduplication must
  retain complete map-back.
- Standard and native representations remain separate candidates. Never
  overwrite native text with a standard/English translation or blindly
  concatenate all source address lines.
- Absence from an open reference is not invalidity. `MISMATCH` requires strong
  positive contradictory evidence.

## Privacy

- Protected addresses and row-level artifacts remain on controlled local or
  Goethe infrastructure. Never send them to public APIs, external geocoders,
  web services, LLMs, prompts, or Git.
- HOLDOUT must not be opened, copied, inspected, profiled, transformed, or used
  for debugging/tuning without final-evaluation authorization.
- Git contains only code, contracts, synthetic fixtures, execution assets,
  documentation, hashes, sanitized aggregate reports, and non-sensitive
  metrics.
- Credentials are runtime-only and never committed, printed, or logged.

## Execution

- Heavy/protected production work is Goethe-NHR SLURM only. When uncertain,
  default to Goethe-NHR.
- Production/heavy commands must invoke the shared fail-closed guard before
  input access and require `SAFE_EXECUTION_SITE=goethe-nhr` plus a non-empty
  `SLURM_JOB_ID`. Do not add a local bypass.
- Controlled directories are `0700`; controlled files are `0600`. Publication
  is atomic into new immutable run directories; failed attempts are preserved.
  Accepted Stage 9 uses permanent reservation, immutable validated artifact,
  registration, atomic exclusive `_COMMITTED` seal, and full reopen validation.
  Reuse in later stages requires verifying the same path/filesystem assumptions;
  accepted Stage 8 publication semantics remain unchanged.
- The Mac is for code, documentation, Git, unit/synthetic tests, small
  diagnostics, lightweight validation, and small authorized DEVELOPMENT review.
- Goethe login nodes are orchestration-only. Run Python/data processing inside
  a scheduled job or compute-node allocation.
- Never use `/scratch`, modify `/work/footprint/public`, or modify the shared
  Conda base environment.
- Code reaches Goethe through Git at an exact pushed SHA. Do not rsync source
  code/Git metadata or pull dynamically inside a job.

## SAFE Pelias

- Preserve the accepted Stage 11 endpoint/mode and omitted parameter policies.
  Stage 12 result limits require explicit frozen retrieval policies; the
  historical `size=1` preference does not select operational N.
- Normal concurrency is 2–4 requests total across the complete process, not per
  worker, shard, node, or job.
- A returned feature is not automatically a scientifically successful geocode.
  Use layer, match type, component/geographic agreement, and contradictions.
- Street, venue, locality, localadmin, region, country, fallback, and other
  coarse results are not usable for point-level research.
- Pelias access requires accepted Stages 0–11, an owner-frozen Stage 12 design,
  validated implementation and separate phase-specific exact-workload
  authorization. Protected calibration additionally requires post-public-probe
  owner freeze of deployment/operations/calibration/tail policies and workload
  preflight approval. Legacy Stage 19 is stale numbering, not a dependency;
  see D092 and the Stage 12 design. No current execution is authorized.

## Source-control hygiene

- `main` is the canonical branch. Use professional project/scientific branch
  names when a branch is required.
- Before integrating or pushing, fetch, inspect status/divergence, preserve
  colleagues' work, and use non-rewriting/fast-forward-safe operations.
- Exclude generated data, outputs, logs, caches, credentials, environments, and
  local tooling state before every commit.
