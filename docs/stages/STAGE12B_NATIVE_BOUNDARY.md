# Stage 12B synthetic diagnostic

## Current local route

Use the controller handoff and bounded inspection for local synthetic work.
This keeps the four scenarios, two independent admission checks, the 100 ms
sampling rule, archive and mirror comparison, and terminal review. The
legacy proof below describes v1. A universal completion guarantee for all
possible short reads is unnecessary for this diagnostic. Never promote
the result to a public, protected or scientific approval.

1. The controller checks the original submission against the intent, job,
   source and independently retained digest. It verifies the factual and
   exact decisions, reserves the existing budget and passes only the bound
   work order and input bytes to the worker. The worker checks its job,
   controller pin, input hash, source and synthetic scope. The controller
   checks current rights before each simulated attempt. The worker needs
   no permission to read the private receipt or ledger.
2. Keep the existing per-stage and aggregate caps. The 205,018 worksheet
   is a warning for the bounded route. No additional slots are granted
   and no hypothetical overlap is credited. Exhaustion stops work.
3. Use the actual inventory and lengths at first capture. Compare the
   export, retained archive and mirror. A log without a writer-time anchor
   is verified only from capture onward. Earlier modification of that log
   may go undetected. Continue checking original workload, selection, input,
   receipt and closure against their independent bindings.
4. **R05 · Offline timing and reads.** Both admission reviews must finish
   within their ordered phase deadlines, including clock uncertainty and
   the five-second closing margin. The local successor removes separate
   fetch, reviewer and publication timers within those phases. It keeps
   the application deadline, absolute expiry and 100 ms sampling rule.
5. In `stage12_post_b_aggregate_inspection_v2`, stream the archive,
   mirror and evidence under one 4 GiB read allowance. Count short reads
   and EOF. Two operations per read limit the inspector to at most
   50 million calls, with other role charges still enforced. Inspection
   has at most 900 seconds within the 1,800-second transaction and the
   authorized window. Reserve the final marker's readback and EOF before
   writing. The report records usage just before the marker. Interruption
   spends the debit. Incomplete sampling stays visible. The historical
   and native review paths retain their existing limits.

Run the local check with network disabled, repository dependencies installed,
and a private temporary directory. No cluster login or service is needed.

```sh
umask 077
PYTHONPATH=scripts:tests:src python -B -m pytest -q -p no:cacheprovider \
  tests/test_stage12_ra_g1_batch.py::test_chain \
  tests/test_stage12_ra_g1_batch.py::test_worker_uses_only_bound_bytes \
  tests/test_stage12_bounded_inspection.py \
  tests/test_stage12_aggregate_inspection.py \
  tests/test_stage12_ra_g1_native.py::test_controller_keeps_private_receipt
```

The local scenario uses invented roles, clocks and scheduler observations.
The simulated submission retains a fixture receipt inside its test archive.
The separate unissued native proposal `stage12_b_disconnected_native_v2`
checks original controller bytes without opening a receipt on the worker
filesystem. A caller-supplied digest alone never establishes custody.
No authenticated live handoff, filesystem isolation, site fit or authority
is demonstrated. The native v2 adapter is described below.
The public outcome contract stays unchanged.

## Native v2 operator procedure · inactive queue amendment

**Unissued.** Only the exact `queue_terms()` successor can be enrolled.
The previous descriptor and historical timing evidence remain read-only.
No grant, deployment, clock mapping, service, submit or review is issued
by this code. Adoption of the following narrow replacements to the B-only
batch procedure and an independently controlled enrollment are both required.

**R01 · Site release channel.** `stage12_ra_g1_enrollment.require` reads one
canonical data-only current record per process (8 KiB maximum). The default
is `/etc/safe-geocoding/stage12-b.current` (physical `/private/etc` on macOS).
For a site-approved alternative, pin `SITE_RELEASE_CHANNEL` as a pair of
canonical absolute path and independent publisher UID in the reviewed
release. Rebuild and verify the source inventory and revision before use.
No environment variable, command argument or caller can select the channel.

The publisher must own the immediate directory and record. Ancestors above
it must belong to root or, for a pinned alternative, the named publisher.
Reject symbolic links, shared writable paths, extra file links, self-publication
and controller or worker write access. Distribution, reviewer authentication,
freshness and reliable withdrawal remain deployment conditions.
Budget one call and 8,193 bytes per role. Pin inode and timestamps for
the process, recheck at gates, individual attempts and transfers, and
stop on withdrawal or replacement. Never read a private ledger on a node.

The external authority checks actual evidence before installing the pins
specified in `verify`. Initially bind the parent with null dependent and
endorsement. Use `selection_pins`, `ledger`, `workload` and the canonical
gate including the independent gate review. Bind the controller UID and
ledger together, the node UID and independent reviewer, roles, exact Git
commit, tree, inventory, compatibility, resource selection, overhead,
uncertainty, nonce and exclusive validity. Preserve the parent byte for
byte. After verified B, attach the sole checked dependent plan and B
terminal identity. After independent inspection, the trusted publisher
must authenticate the named reviewer and bind `publication_pins` and
the dependent digest in the endorsement. Use fresh processes after these
atomic changes. The controller cannot supply its own approval. Never
roll back a release, replace the original ledger or renew an expired job.
There is no operator override. Keep the existing Q2 and direct-recovery
checks, exact compatibility review, controller trust, owner authority and
site-approved clock mappings. A stronger applicable isolation rule vetoes
this shared-principal evaluator. A role label or hash alone supplies no rights.

Use the same reviewed pushed revision for both jobs. Require the exact clean
checkout and source inventory, both launchers, private exclusive ledger,
reviewed role inputs, mapped clock uncertainty and policy bindings. Verify
the site runtime, resource selection and capacity on the actual allocation.
Use only the authorized controller's exclusive directory for originals.
Keep it disjoint from the export and allocation. Keep the admission pin in a
separate controller publication path. The permission boundary for these two
files is in the allocation reader. Neither file belongs on the worker.

1. In `scripts/stage12_ra_g1_bounded.py`, use `precharge` with the original
   B0 and nonce. The checked runner takes exactly the resulting
   `submit_argv` once. `retain` records the original joined response and
   receipt. Use `deliver` to publish only B_ADMISSION.record exclusively.
   Use `confirm` on the actual remote readback. Publish and reread the
   resulting detached pin before disconnect. Never reissue after uncertainty.
2. The B command uses `cluster/goethe_nhr/stage12_ra_g1_bounded.sbatch`.
   Both jobs use footprint/general1, one node, one task, two CPUs,
   no requeue and nonwaiting submission. B uses 6 GiB and 8,400 scheduler
   seconds. Collection, review, binding, diagnostic and terminal verification
   share 8,160 s with phase limits 120/480/240/7200/120 s. Each of the two
   evaluated decisions must be reopened before use. The supervisor hashes
   the order and input. The worker checks the same identities before attempts.
   Preserve 106 expected simulated attempts, 107 maximum and zero dispatch.
   Replace the submission-relative cutoff in clause 4 only for this
   selector. Preserve immutable B0 and record queue time separately.
   Enforce the 8,400 s wall from scheduler start, 8,160 s from the original
   shell origin and durable closure before E minus H minus 2,840 s.
   Apply clause 2 at the actual start after queueing as well. Deduct
   uncertainty at both edges and 999 ns for the shell submission sample.
   Preserve stricter overlapping checks and every other clause 4 limit.
3. On explicit return, verify the original tail and supervisor state.
   `start_capture` spends the only B query. Require the job, batch and extern
   completed with zero exits. Preserve the raw answer, including failures.
   Check the strict remaining reserves plus overhead and uncertainty at
   entry (11,220 s), return (2,840 s) and export entry and submit (2,820 s).
4. Reopen B through `post_originals` during construction and at transaction
   entry. `begin_export` binds the plan and yields the sole submission argv
   and its connected response handler. Use the distinct job and
   `cluster/goethe_nhr/stage12_ra_g1_direct_export.sbatch` with 4 GiB
   and 1,800 scheduler seconds. Replace only clause 7's continuous watch
   and associated timing for this selector. Keep active time below 1,800 s
   with nontransferable stops of 880 s for original preflight through
   confirmed submission, 900 s native and 20 s for one explicit return.
   Preserve 15 s submission, absolute expiry and 2,820 s reserve at
   entry, submission and actual export startup. No queue or visibility
   time is an active debit. Both consume absolute validity.
   Feed the joined original response to the callback. Publish its small
   private `POST_ADMISSION.record` exclusively in the plan controls
   directory through the authorized controller, verify exact readback
   with its confirmation callback, then retain the returned binding and
   independent digest before disconnect. Never transport the receipt.
   The node refuses early arrival, another job or a second output.
   On explicit return require over 1,040 s plus H and uncertainty.
   `start_post_capture` restores charged counters from the pinned
   handoff, spends the sole return and reopens the original seal.
   Replace the observation bank with one four-unit capture under clause
   6's 15 s query, 250 ms cleanup, 5 s closure and 20 s total limits.
   Retire all other observations. No retry on partial accounting.
   No continuous clock or progress claim across either disconnect.
5. Call `stage12_ra_g1_direct_recovery.recover_archive` and independently
   `reopen_recovery` with the original controller bindings. Require more
   than 1,020 and 120 s remaining respectively plus overhead. Preserve the
   900 s transfer and 120 s inspection stops, archive, manifests, mirror,
   logs, charged reads, exclusive spend and closure records. The independent
   reviewer checks the complete report and manifest (each 1 byte to 4 MiB),
   then `final_outcome` joins the independently endorsed original publications
   with the exclusive controller record `outcome.checked`. Require all four
   cases, actual negative rejection, original reopening and administrative
   coverage through FINAL. Keep AP coverage separate, including the inclusive
   100 ms bound. Recovery alone never qualifies a workload.

On any missing, stale or changed binding, short or unjoined transfer, timeout,
exhaustion or lost client, retain the first failure and all partial originals.
An uncertain submission requires reconciliation of that same intent. A spent
role cannot restart in a fresh directory. No output grants service authority.

## Historical native v1 boundary

Scope is the disconnected no-service B and one dependent POST_B in
[the adopted scope](STAGE12B_DISCONNECTED_B_OFFLINE.md). No window, issuer,
activation, submission, custody or scientific decision is supplied here.

## Stop before submission

The 512 successor fixes 204,860 B creations. In the retained RA-G1 preparation
worksheet the four cuts require 679 timing creations including close. The
diagnostic permanently charges 1,501 under ApplicationControls. Substitution
gives 205,018 with the full other planning terms. The 158 difference is a
conservative proof gap. Neither observed file counts nor the non-B partition
can fund it. Preserve all limits. Require an exact producer map proving overlap
or tighter actual bounds within the unchanged reservations, including failures,
as well as original-read and check charges for delegated replay.

The existing spooled scripts change to the selected source. Keep their fixed
paths and the seven direct consumers. The proposed layout excludes test
actors. The calendar, Q2 and reviewed direct-recovery proof retain their
original scopes. A digest or an old grant cannot enroll a release.

The native modules inspect proposed layouts, submission and collector
originals, independently reconstructed binding members, supervisor waits,
query records, export plans and proof joins. They cannot publish a decision
or start a transaction. The new selector stops in selection and environment
validation. Live coverage worker entry and non-test POST_B export and transfer
are locked on this revision. Historical readback remains distinct. The live
binder still expects the original reviews. Allowing a receipt through the
worker sandbox or substituting a delegated verdict there is unsafe without
the missing resource and authority bindings.

## Offline checks

From a clean source export, run the focused tests in
`tests/test_stage12_ra_g1_native.py` and `tests/test_stage12_native_spool.py`
using the project environment with network denied. The spool test runs shell
syntax, extracts actual argument expansions and parses them without executing
a submitted script. The pipe child emits invented bytes. No controller runs.

A later release would still need independently pinned software and decision
logic, valid site terms including shared principals, accepted clock mappings,
a current grant, custody, a single-use ledger and preflight. Only the same job
can supply real platform facts, both binding vetoes, native isolation and
coverage through FINAL, durable closure and subsequent terminal evidence.
The export needs its own activation and continuously connected controller.
An interrupted transaction stays incomplete. Integrity alone cannot qualify B.

## Prompt 12 · Native resource decision

**Specific bound unproved.** Keep both live vetoes. No cost projection
below enrolls a release or changes an adopted reservation.

The numerical worksheet is P2 (continuation plan lines 26–36). P3.2
requires actual source and operation compilation. R5 requires the full
union including failure, with no reset. The 512 s successor retains
stage caps 77,767 / 44,478 / 24,369 / 23,293 / 30,177 / 760 / 2,008 /
2,008. Stage 5 includes the remainder. The permanent worker debit
replaces 679 in the conservative comparison. Its second call site is
guarded by absent controls. It cannot be added twice or reduced to 679.

The sample and ACK are separate event writes through Journal.event,
s12_storage.write and exclusive. Each incurs one EVENT_FILE claim and
one independent audit-hook observation. A failed create still counts.
The eight inventory versions per phase have their own pre-open counter.
The sampling file-entry reservation and event reservation are additive
in P2 even though their actual paths intersect. No blanket deduction
from the 93,856 entries or 57,237 tokens is authorized. No transfer from
the separate 240 MiB / 1,544 administration partition is available.

The native binding comparison now caps each original at its independently
expected length within 4 MiB each and 16 MiB total. Including all seven
grant rereads, one comparison needs at most 16 MiB + 128 + 7×32,769
original calls and the same conservative byte quote. Keep the two
collector wait opens. Reject invalid raw collector prefixes and metadata
partition overruns after the handoff suffix. Bound coverage writer rereads
by the original length plus the EOF probe, even on substitution. Retain
legacy writer behavior. The compiler lacks a selected native replay row
and the sandbox excludes the private receipt. No new path is authorized.

Direct counters precede their own final write. The inactive publication
reader checks the exact cohort, sort generations, creation and write
prefixes, transport joins and necessary room for that write, EOF
and minimum operations for each role. The direct codec retains two
creations and 32 KiB per role. This is a rejection check. Actual final
usage, interrupted suffixes and the complete mirror read count still
need independent evidence. A 65,536-file nonempty mirror alone could
consume all 131,072 review reads, even before the archive.

A future proof needs the exact delivery, decision, replay and failure
operations mapped to each existing stage and counter. Preserve independent
custody, permanent precharges and the one-shot clocks. Keep the receipt
outside worker reach unless a separately authorized exact interface exists.
Use tests/test_stage12_ra_g1_native_costs.py and
tests/test_stage12_native_post_costs.py in a private network-denied
source export with the existing environment. No live command is supplied.

## Prompt 13 · Representative B only

The owner prospectively permitted a separate R5 union test alongside
additive P2 under the single rule in REMEDY.md, SHA-256
`d4fc5b4305af6baf7c605854e47400d6969ea26e16c995d29c0215aad5c79af2`.
The decision changes no ceiling, grants no numerical credit and confers
no access, custody, release or operating permission.

`scripts/stage12_ra_g1_resource_proof.py` is a local cost experiment
outside the native package. Bind an independently checked projection
and compiler inventory. The CPython counter checks the actual writer
and inline sampler code identities at the EVENT_FILE claim. It examines
only the known producer calls in the synthetic tests. The original
debit precedes even a failed exclusive open. A different writer cannot
spend either sampler partition. A sample alone uses one slot, its ACK
uses a second. Queued work, unspent slots and repeated bytes earn no
credit. Each phase has two ordinal ranges of A, at most 19Q+40 other
events, four sampling terminal provisions and eight inventory versions.
Keep the remaining F-only allowance and independent audit in full.

The experiment proves a local injection under these guards. It does
not prove a complete mapping of all native producers or their failure
suffixes. P2 remains 204,196 − 679 + 1,501 = 205,018 against 204,860.
The conditional subtotal 158,122 cannot fund missing operations.
Private receipt delivery and custody lack an approved original-only
interface. The real worker remains denied.

For the projected POST_B consumer, even the seven mandatory source
files can exhaust the 131,072 calls with legal short reads. The
offline pre-export refusal uses the existing inventory in memory.
No original access or slot is required. The byte ceiling alone cannot
guarantee a complete archive and mirror reopen. A short-read refusal,
incomplete publication or lost connection leaves the transaction
incomplete. Keep both submission vetoes and the connected one-shot
export. No live reader or worker is changed.

Use the focused network-denied tests in
`tests/test_stage12_ra_g1_resource_proof.py` and
`tests/test_stage12_ra_g1_reopen_cost.py` in a private export. The
scaled two-root test exercises integrity only. Its workload remains
explicitly incomplete.
