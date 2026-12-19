# Stage 12B • Registered 12A planning

This guide covers the integrated first consumer of accepted Stage 12A
evidence. It follows the [standalone verification design](STAGE12B_VERIFY_CATALOG_V1.md).
For subsequent no-service B and POST_B work, use the
[native diagnostic record](../stages/STAGE12B_NATIVE_BOUNDARY.md).

## Current offline planning

**R04 · Reserve at binding.** Use `stage12b_registered_offline_prefix_v2` for
the registered offline planner. Keep the 11 scientific intents, including both
N branches, and the same category names. Price only active categories.
An omitted category must have zero budget and zero allocated units in
every slot. Describe only `plan-calibration`
and, optionally, the next `build-workload` reservation. The latter can be
bound and independently reopened. Execution still stops after planning.
No dispatch, selection of operational N or scientific publication is possible
through this model.

The first operation must fit the approved cumulative byte and creation
ceilings. At each binding and replay, add all preceding charges, including
unused or failed bindings. Require a successful predecessor before proceeding.
Price partial writes and include 256 MiB and 4,096 creation attempts for
safe closure in each reservation. Refuse an unaffordable next step before
appending it. A smaller plan grants no extra resources, restart or refund.
The full v1 graph remains available for its original consumers and records.

**R03 · Verify once per immutable reader.** The integrated planner can reuse
a digest inside one catalogue reader only when the operating system enforces
content immutability on the registered file. The reader checks the opened
file's identity and Linux fs-verity or the BSD system immutable flag under
an unprivileged user. It never sets a flag. A read-only mode or matching
filename alone is insufficient. A changed identity stops the reader.
Without proof, use full hashes. Each independent reader starts from scratch.

In the synthetic two-reader test, enforced immutability reduced nine full
reads to two. Continue budgeting for nine. No production filesystem support
or elapsed-time saving has been measured. The registration, admission,
lineage checks, selection comparison and independent reopening still apply.

## Original decision of 17 December 2026

Amir directly adopted the three clauses and release tests on lines 26–32 of the
first-consumer memo (SHA-256 `62ae2afc6af923bd3465582c833f1c3ce43129e0ea3292ac617ab039b0862d6f`)
for **inactive local implementation and synthetic verification only**.
The submitted instructions have SHA-256
`2dc9c3fec4ccb6a8e112bcf7c1a713e0b14bcee3c61028fc1d708e013e012d1b`.
The base is `489184c6d9c62040286d0a03aade6c30d9d99c12`.
The accepted 12A decision `61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`
and completion `2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910`
remain unchanged. This record supplies no runtime authority, workload,
permission, release, scientific result or allocation.

## Original v1 contract

* Use `stage12b_registered_plan_configuration_v1` with
  `stage12b_registered_plan_graph_ra_g1_v1` for the first required LP-1
  `plan-calibration` / `SEAL_SELECTIONS` slot. Require LOCAL_AUTHORITY and
  protected_input for the verified, registered published STAGE12A original.
  No builder, placeholder receipt, speculative subset or standalone first job.
  Legacy descriptors, graphs and standalone verification remain separate.
* Precharge all 32 categories, the fixed and conditional arms, all
  original-read allowances and closures. Reserve 105,805 full-C works,
  two tails up to 2,000 each, seven paired subsets up to 400 each and
  105,805 possible direct-N works. The graph admits at most 642 slots.
  Bind actual members and subsets later. Four distinct grid sizes are
  needed for seven paired intents. C equal to 5 would collapse the grid
  and fails this version. No operational C, T or N is selected here.
* Each binding authenticates its own executable and runtime inventory,
  scoped grants, registration, monitor role, budget, identity and disjoint
  output roots. Identical release bytes may recur only under a fresh binding
  covering that full inventory. A new environment changes its identity.
  Keep one immutable allowance vector. Verify certified skips and the genuine
  predecessor BEGIN, FINISH, precharge, resource returns, counters, monitor
  streams and original approval chain. No refunds or restart from markers.
* Validate capability and depths before opening the original. Each of the
  two independent reads uses an uncached read-only main, relation and
  fingerprint verification, read-only ATTACH and its own writable selection
  database. Use separate flat directories and a third empty FILE TEMP root.
  Keep usage outside these roots. Recompute the sealed core with read-only
  registry access. Bind the single aggregate (at most 8 KiB), core and
  inventories through FINISH. Withhold success through both waits, replay,
  current authority check and final readback.
* The synthetic parent starts the supervisor once, parks it across the
  separate collector and checker processes, and releases it to start one
  worker. Five Python roles, at most four concurrent processes, 256 threads
  and 256 utilities. Real PIDs and waits are used. Kernel identity originals,
  control records, permissions and depths are fictional. The checker validates
  a preconstructed synthetic binding. It has no real issuance capability.
  Monitor setup and worker with the waiting supervisor and parent included.
  The registered worker clock starts at entry and the enclosing clock includes
  prologue and waits. Keep 500 ms nominal sampling and 1 s start, gap and
  acknowledgement limits through FINAL.

## Inactive DEVELOPMENT interface

The [operator template](STAGE12B_OPERATOR.md) describes the phase sequence.
The separate `stage12b_registered_native_plan_configuration_v2` adapter
accepts only DEVELOPMENT metadata for the accepted 12A original. The
synthetic entry refuses this schema. The site and release guards remain
mandatory before any controlled input is opened.

The site must bind a waiting worker to the actual scheduler and monitored
processes. Its `native_entry` records `invocation_ns`, `worker_pid`,
`worker_start_ticks`, `completion_sha256` and `owner_acceptance_sha256`.
The invocation clock includes setup. The runtime inventory must cover both
the CLI loader and `s12b_verify_catalog.py`. The current consumer grant,
published-file registration, independently reopened 12A completion and
owner acceptance must agree with the exact catalogue and source lineage.
Reusing a selection never permits writing to the original.

## Qualification boundary

Use the isolated, network-denied runner with
`tests/test_stage12b_integrated_plan.py`. Slot 1 alone has synthetic command
execution. The next binding can be checked and reopened on invented records
without a second BEGIN. Larger arms are metadata and proof checks only.
The shared site guard and `S12B_PLAN_RELEASE_UNISSUED` stop live admission.
Synthetic process context, the aggregate session and continuation checks
remain closed to DEVELOPMENT. The local adapter checks supplied records.
Actual site launch, independent issuance, runtime process identity, monitor
coverage and the parent close still require controlled qualification.

Before seeking protected planning, require completed independent no-service
qualification, separately authorized public qualification on that same source,
reviewed capability and depth evidence, controlled source-use and controller
delegation, registration, executable and monitor bindings, scoped current LP-1
authority, denial of transport, and measured fit. The no-service qualification
has its own controls and needs no protected input. Proof of fit includes nine
hashes, two validations and selections, inventory, closure, simultaneous
scratch and deleted-open TEMP. Retain the 7,200 s processing and 7,440 s
scheduler limits, 5 GiB RSS, 256 MiB generated SQLite main, 8 GiB visible
generated stop, next-write protection plus 1.25 GiB and 4,096 inode floors.
Count the pre-existing original once. Native and physical maxima remain
NOT_PROVEN. Any failed gate preserves evidence and stops the attempt.
