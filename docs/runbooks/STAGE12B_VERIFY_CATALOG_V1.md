# Stage 12B verify-catalog v1 · operator handoff

**Standalone verification checkpoint, 17 December 2026.** The Stage 12A
[accepted completion and consumer design](STAGE12B_OFFLINE_CATALOGUE_READINESS.md)
stand. The 2026-12-17 instruction authorized implementation and synthetic
qualification only. This revision gives the proposed operation its own command.
It issues no release, registration, consumer grant or scientific decision.

The later [registered planning route](STAGE12B_REGISTERED_PLAN_V1.md)
combines the first required catalogue verification with planning. It avoids
a separate verification job where the reviewed operation fits. Read the
[native diagnostic record](../stages/STAGE12B_NATIVE_BOUNDARY.md) for the
subsequent B and POST_B implementation boundary.

## Executable boundary

One offline phase, one required slot (ID 1), zero attempts, events and service
members. The new configuration is `stage12b_verify_catalog_ra_g1_configuration_v1`.
The authority, CURRENT and workload codecs are
`stage12b_verify_catalog_{authority,current,workload}_ra_g1_v1`.
The predicate is `STAGE12B_VERIFY_CATALOG_V1` in
`stage12b_catalog_resource_roster_ra_g1_v1`. See `s12b_verify_contract.py`.
The legacy schemas and command roster retain their meanings.

The command shape for release review is

```sh
python -m safe_geocoding_pipeline.preprocessing.stages.s12b_verify_catalog \
  verify-catalog --configuration "$CONFIG" --configuration-sha256 "$CONFIG_SHA" \
  --runtime-port "$RUNTIME" --runtime-port-sha256 "$RUNTIME_SHA" \
  --authorization-sha256 "$PHASE_SHA" --output "$REPORT" --scratch "$USAGE"
```

All paths are fixed and absolute. RUNTIME names the imported `s12_b2_runtime.py`.
The installed entry and direct port require the site guard, then refuse with
`S12B_SUPERVISOR_RELEASE_UNISSUED` before input. Only the isolated Python test
harness supplies fictional kernel observations, clock origin, fixture issuers
and the child bootstrap. The process code enforces SYNTHETIC scope. There is
no CLI override. Live use needs a separately reviewed launch adapter and
release that implement the ordering below, including real kernel observations
and the independent parent. Removing the refusal alone cannot enable it.

The synthetic parent fixes the configuration digest before spawning. The
supervisor launches a fresh worker. The worker enters the real CLI session,
setup and worker streams, claims the permanent budget and pending slot,
verifies the catalogue, then performs a second, fresh read-only verification
and closes under monitoring. Each wait requires a bounded pipe result and
actual normal exit. One monotonic cutoff covers both spawns, both waits
through exit and the terminal work. The supervisor retains the worker wait
and verifies both tails. The parent records the supervisor return, replays
setup, and calls `finalize_worker_pending` to recheck the original role,
precharge and worker stream. It checks the original setup binding, grants,
CURRENT, counters, terminals, frozen report and TEMP again before success.
Final readbacks must fit the remaining budget.

Expected outputs are one exclusive, canonical
`stage12b_catalog_verification_v1` aggregate report (at most 8,192 B), the
separate scratch usage receipt, immutable ledger/precharge and pending
records, setup and worker streams with originals and terminals, both returns,
counters and a freshly read slot success digest. Match the accepted catalogue,
registration and Stage 11 binding, 35,000 DEVELOPMENT sources and 105,805
planned requests, full lineage, source-first map-back, no-query and contextless
counts. The opener adds no scientific or registry records. No calibration,
C/T/N selection, service permission or Stage 12 acceptance follows.

A separate cold invocation is optional. A later required consumer could share
its own already authorized first validation and fresh opener with this
aggregate verification if its reviewed scope, exact budget and frozen
outputs explicitly bind the same checks. No extra pass is intrinsic to
computing the counts there. Existing planning and preflight grants cannot be
exchanged for this slot, and a prior report cannot replace a required open.

## Shortest authorized order

1. **Before consumer admission**, the controlled-storage operator must have
   authority to observe the published leaf and canonical private ancestry
   twice without reading rows. Check journal/WAL/SHM absence and stable
   filesystem root and file identities. The independent registrar joins
   device, inode, length, mode, owner, link count, nanosecond mtime and ctime,
   and allocated 512-byte blocks to the accepted seal and digest in
   `stage12a_published_original_v1`. The retained input has a separate inode.
   Use the existing completion and owner decision. No new producer check.
2. **Before allocation**, qualify the exact source closure including the new
   command, supervisor and monitor codec. Fix the role roster, risk inventory,
   limits, private paths, institutional scope and independent issuer. Require
   a reviewed exact pushed revision for any eventual execution. Preauthorize
   a resource-only collector and the operation that may follow. A public or
   representative role supplies no DEVELOPMENT permission. Registration may
   share an allocation only with a separately empowered prologue in the same
   budget. PROTECTED_SETUP has no protected input authority.
3. **Inside a preauthorized allocation**, the parent must start and hold the
   actual supervisor before the collector calls `capture_supervisor_context`.
   Reserve an exclusive empty 0700 TEMP root, pin its device, inode, mode and
   UID, and collect capacity, environment, process, boot, namespace, mount and
   cgroup originals. Bind the resulting runtime inventory in the external
   `stage12a_handoff_release_v1`. Bind the published registration, monitor
   role, budget, registered paths and their digest. Capture context against
   these paths, selection and the future binding pathname while that same
   supervisor is alive. Never precompute a PID or replace the supervisor.
4. **Before starting the worker**, the independent issuer binds the exact
   dossier, acceptance, registration, release, role and budget in the v2
   consumer permission. Bind workload parameters first, then the projected
   resource scope and assurance binding, allocation limits, local authority,
   CURRENT, ledger slot binding and finally the scoped runtime authority.
   The graph projection excludes its own slot pointer and runtime authority.
   Runtime authority excludes only its own pointer. The final configuration
   and executable digests must reach the waiting supervisor and parent
   independently. The collector cannot issue its own grant.
5. The same allocation can cover this sequence, worker, opener and terminal
   verification **only** if all roles, elapsed prologue time, resources and
   independent issuance fit. Map collector, binder, worker, supervisor and
   independent terminal verifier to the existing five Python roles with at
   most four simultaneous processes, 256 threads and 256 utilities. Finish
   collection/binding before worker entry. The current kernel PID tuple covers
   the worker and supervisor (optional timeout), excluding the parent.
   Qualify parent coverage and aggregate accounting under the same limits.
   The synthetic fixed configuration exercises the post-issuance chain.
   A live parked supervisor, independent issuer channel and parent coverage
   remain deployment work.

## Unissued no-service qualification plan

Use existing matching site evidence first. The smallest useful additional
measurement is a **single** institutionally authorized site check on the
target build and filesystem with no service access. Start with a bounded
invented read-only input and the same private TEMP route under the actual
monitor. Use the command shape above only through a qualified site adapter.
Do not label synthetic inputs DEVELOPMENT. Measure imports, each source and
backend digest, first and subsequent observations, kernel acquisition and
acknowledgement gaps, both opens, both waits and both stream replays.
Measure the 4 KiB checked hash route on existing authorized representative
bytes. Verify filesystem and VFS routing, visible names, unlinked descriptors,
allocated blocks, inodes, capacity, memory and cleanup during an actual spill.
Use authorized matching full-scale measurements for native time and spill
sizing. Otherwise those quantities remain unknown until a separately
authorized zero-service use of the exact original. Instrument its existing
two opens without a fifth hash or a duplicate probe. A tiny run alone cannot
support a full-scale selection.

For comparison only, use one node and task, two CPUs, 6 GiB requested memory,
5 GiB aggregate RSS stop, one offline slot, three SQLite invocations including
the TEMP controller, no DuckDB or transport. Keep all lower site and selected
limits. The following is an arithmetic fit test, with no resources selected.

| Scope | Ceiling | Margin kept inside it | Work that must fit |
|---|---:|---:|---|
| Setup | 300 s | 30 s | All prologue time, both launches, bootstrap and monitored setup |
| Worker | 6,600 s | 60 s | Authority refresh, precharge, two complete opens, report, FINISH and FINAL |
| Terminal | 300 s | 30 s | Genuine returns, supervisor checks, parent replays and success readbacks |

Processing is capped at 7,200 s and scheduler time at 7,440 s. Carry any
elapsed collection time into the shared cutoff. The 240 s scheduler margin
cannot extend processing. All UTC validity windows also bind. Queue time is
separate and unknown. Each START and every subsequent observation gap through
FINAL must meet 1 s with nominal 500 ms observations. These are resource
observations only. Nine of 55 measured inventory evaluations occur between
command entry and START. Even with no other work those nine have about
111 ms each on average. Keep fresh checks at their authority boundaries.

* Two hashes per read-only open cost **193,851,752,448 logical bytes** at
  48,462,938,112 B. Include 47,327,092 calls and 193,851,752,452 requested
  bytes with EOF probes. Add 50 envelope/header calls (2,315,940 B at known
  lengths), both native relational validations and control reads separately.
  The two explicit report reads and four inventory scans gain three explicit
  reads and three inventory scans during closure. No terminal catalogue hash.
* Keep the 256 MiB SQLite main limit on other databases and 8 GiB stop on
  generated registered visible files. Only the verified immutable registered
  original has a separate role. Count its occupied blocks once. Keep fresh
  capacity floors of 1.25 GiB and 4,096 inodes and the separate 256 MiB and
  4,096-creation closure reserve. Each validation builds three transient
  expected tables. The monitored root is the actual SQLite FILE and Python
  TEMP root before use through close. Named unassigned files fail. The
  scratch receipt is outside it. A local 2 MiB spill changed the registered
  directory yet left it empty while an unlinked file held 2,138,112 bytes.
  Directory scans alone cannot bound the peak. Native and physical maxima
  remain `NOT_PROVEN`.
* Retain up to 14,410 monitor rows, 236,322,816 B and 28,848 creations under
  the existing selection limits. With S setup and W worker rows, the parent
  now also replays setup and checks original membership. Allow up to
  `42 × (S + W) + 6` observation-file read calls and
  `80,896 × (S + W)` returned bytes. Separately budget kernel, source,
  registry, control, temporary and terminal work. The read meters have scoped
  coverage. Include grant-directory, CURRENT, graph and administrative
  readbacks outside those meters when sizing. Six terminal writes reserve
  49,152 B. No reset across waits.
* At assumed effective hash rates of 30, 60 and 120 MiB/s the hashes take
  6,162, 3,081 and 1,541 s. With two illustrative 800 s native passes,
  300 s combined setup and closure, and 25% headroom, totals become about
  168, 104 and 72 minutes. Worker times alone become 9,703, 5,851 and
  3,926 s against 6,540 s usable. The illustrative minimum rate is about
  50.9 MiB/s for that worker budget. The slow case fails. The faster cases
  require measurements, including each separate margin. The old 781.888 s
  producer reopen used different checks and cannot establish this rate.

Stop on any missing or changed authority, path, identity, stream, deadline,
capacity, monitor or return evidence. Preserve partial directories, waits,
logs and charges. Never infer success from a pending marker or report.
Reconcile an uncertain return against the same immutable originals.
Later historical reuse requires the existing independent terminal authority.
No manual success, resumed marker, replacement or refund is implied.

**Next decision** — establish whether the institution can provide the
preauthorized collector, independent issuer and parent coverage for this
exact zero-service topology within unchanged limits. Without them the
controlled route stays closed. This guide contains no live job-status check.
