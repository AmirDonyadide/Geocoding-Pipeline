# Stage 12B offline catalogue verification

**Initial catalogue rehearsal, 17 December 2026.** The phase and resource
discussion below records that checkpoint. The later
[verify-catalog command](STAGE12B_VERIFY_CATALOG_V1.md) and
[integrated planning route](STAGE12B_REGISTERED_PLAN_V1.md) retain their own
versions. For the later B and POST_B release boundary, use the
[native diagnostic record](../stages/STAGE12B_NATIVE_BOUNDARY.md).

Stage 12A is accepted for the exact DEVELOPMENT completion
`2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910`. Its
local owner decision is `61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`.
The accepted original contains 35,000 sources and 105,805 unique planned
requests. This runbook covers catalogue admission and verification before
calibration, with zero service attempts.

## Rehearsed path and release boundary

1. The selected resource paths name an independently authorized release,
   registered original, versioned monitor role and per-slot budget. The
   worker checks phase authority, release source/runtime/monitor identities,
   the Stage 12A dossier, owner decision and active consumer permission
   before its monitor observes the published file. Its setup scope and
   command scope retain their own coverage and clocks.
2. The worker claims the exact invocation budget and writes PENDING under
   the existing protocol. The catalogue-only body uses the ordinary
   read-only admission path. It verifies hashes, relations, foreign keys,
   Stage 11 semantic/map fingerprints, representation lineage, and
   membership reconstruction. Its single result contains hashes and
   aggregate counts, including source-first map-back, no-query contexts and
   contextless sources. The report is written exclusively after the native
   reader closes.
3. The worker freezes that result and starts the independent opener while
   the monitor remains active. A fresh reader repeats the checks, compares
   the sealed report, closes, and writes no scientific output or registry
   record. The monitor records FINAL and retains original, acknowledged
   stream and worker evidence.
4. The qualified supervisor retains the genuine worker wait and uses
   `verify_registered_tail` and `verify_setup_tail`. Its independent
   parent retains the genuine supervisor return and calls
   `finalize_worker_pending` against the prelaunch configuration. The
   finalizer rereads the worker stream and checks precharge before issuing
   success. Later admission can use `require_worker_success` to reverify the
   terminal records and both monitor histories without a catalogue hash.

The catalogue-only verifier and opener are implemented. The synthetic
integration uses the existing fictional monitored slot as a carrier and
substitutes both science callbacks. It runs the real catalogue reader,
RA-G1 worker, independent reopen lifecycle and terminal evidence interfaces
on a fixture. The catalogue opener checks executable bytes, authority and
the report. It needs no generic calibration scratch-opener directory. The
wait fixture uses a genuine empty local child. Live process supervision,
kernel observations, PanFS behaviour and cadence remain unqualified.

At this rehearsal checkpoint, the CLI and frozen RA-G1 graph had no catalogue-only
phase. `plan-calibration`, `offline-preflight`, and the final `reopen`
have other scientific prerequisites. The minimum inactive extension is
a separately versioned catalogue-only phase and exact offline
configuration/authority shape with its own single-slot graph roster
and report. Its CLI would specify `verify-catalog` and use the same
explicit configuration, executable, phase authorization, output and
scratch bindings. It would select only the verifier/opener above and
require the live supervisor and parent wiring in steps 3–4. A DEVELOPMENT
call requires the actual `verify-catalog` phase and its exact authority.
The approved runtime cannot currently bind that phase. The qualifier
must review the executable closure, proposed phase/graph version and
resource selection together. The old roster, schemas, allocations,
precharge, failure and authority gates remain intact. This checkout
did not register that phase or contain an eligible live command. The later
standalone implementation is recorded in the linked verify-catalog guide.

## Records for the first controlled verification

| Responsible role | Required record and timing |
|---|---|
| Authorized controlled-storage operator | Obtain one read-only observation of the published `artifact/catalog.sqlite` before consumer admission. Use an existing institutionally authorized metadata route on the selected filesystem, if available. Otherwise the bounded observation needs its own approved controlled role. Collect stable canonical ancestry, filesystem root device/inode/mode/owner, published device/inode/size/mode/owner/link count/mtime and ctime in ns/512-byte allocated blocks, and journal absence. Compare both identity readings for stability and bind them to the approved filesystem. Keep them controlled. The retained input identity is separate even when bytes match. |
| Publication registrar | Issue the exact `stage12a_published_original_v1` for the accepted completion and canonical leaf. Bind the nine-field identity and the `stage12a_registered_immutable_sqlite_input_v1` resource object with disjoint generated roots, occupied bytes, hash-pass and metadata budgets, and native open count. Bind the observed bytes and seal to the existing publication evidence. This metadata step precedes the consumer grant and adds no full catalogue hash. |
| Release reviewer and resource/monitor authority | Approve the exact catalogue-only phase and topology, source Git SHA and inventory, runtime inventory, monitor source digest and codec in `stage12a_handoff_release_v1`. Bind the file's registration, leaf and filesystem identities and disjoint generated paths to `stage12a_monitor_role_ra_g1_v1`. Select the exact registered paths record, resource profile, namespace and fixed invocation budget. Qualify the actual supervisor process and registrar under existing authority. |
| Approved allocation operator and independently empowered authority issuer | Preauthorize the site, purpose, population, permitted actions, resource selection and source-owned collector before any allocation. Inside an authorized allocation, collect the initial environment/capacity originals. The successor runtime inventory includes the environment digest. Bind that inventory in the final release, then bind the role, budget and registered paths. Use `capture_supervisor_context` with that fixed selection, the declared binding pathname and registered-paths digest to retain the actual job/process/cgroup/mount originals. The independent issuer binds these to the exact configuration scope, selected binding, local authority/CURRENT record and offline workload, then issues the active phase grant. The `stage12a_consumer_permission_v2` and input registry bind the exact dossier, acceptance, registration, release, monitor role and budget. |
| Qualified supervisor and independent parent | Start the worker after the exact binding and grant are current. Keep the resource-only prefix, worker, monitored independent reopen and supervisor finalization in the same selected invocation. Capture genuine wait and return evidence as the components finish. Charge the three scopes and closure within the original time and process limits. |

Published metadata registration can precede the consumer allocation.
A registration prologue needs explicit authority and an approved place in
the invocation if it is to share that allocation. The current consumer
requires registration at entry. Preallocation authorization covers the
collector and the scope. It cannot supply genuine job facts yet. The
binding and exact phase grant follow those facts before the worker
starts. Current `PROTECTED_SETUP` denies protected input and the
representative/public COLLECTOR and BINDER roles do not extend to
DEVELOPMENT. A live release must bind the separately empowered
collection and issuance arrangement. The collector cannot issue its
own grant.
See the [successor operator evidence](STAGE12A_HANDOFF_SUCCESSOR.md).

## Unissued resource estimate

This estimate applies to one proposed, cold catalogue-only slot
with one normal verification and one fresh independent reopen.
It excludes earlier verification by the producer and later
historical admission. The original size is 48,462,938,112 B
with SHA-256 `e582693e78bca02df5091d1bbf7ec3e8abcf6db7c2c4247ad099ae17567bca11`.

| Component | Executed operations and reservation basis |
|---|---|
| Trusted metadata and registration | Bounded control, envelope, registry and role reads, header and stable filesystem identity checks. Two readers precharge 50 envelope/header calls and 2,315,940 B using the accepted member lengths (593 B binding, 143,738 B accepted inputs, 412 B seal), bounded EOF probes and two 2 B headers. The current gate also rereads exact authority originals and source/runtime evidence, including five backend digests per successor inventory evaluation. The independent fictional check saw 55 evaluations, nine before worker START. Charge these separate reads and qualify the 1 s START and maximum observation gap on the exact selected release. No catalogue-sized read or copy in this row. |
| First verification | Two full hashes from the admitted constructor and `verify()`, one read-only SQLite main open and one relational validation pass. Durable output is one aggregate report, capped at 8,192 B. |
| Independent reopen | Two full hashes, a second read-only SQLite main open and a second relational validation pass. Two explicit report readbacks precharge 16,386 B in total, apart from four report hashes in frozen-source inventory and graph FINISH verification on the rehearsed path. The opener creates zero scientific or registry records. |
| Full file hash total | 193,851,752,448 logical bytes. At 4 KiB plus the EOF probe, precharge 47,327,092 attempts and 193,851,752,452 requested bytes across the four hashes. Keep additional source/control/monitor charges within their exact selected budgets. |
| Native and temporary activity | One in-memory SQLite connection scopes TEMP for the command. Neither a named scratch database nor ATTACH is used. Each validation builds three transient expected-membership/tuple/stratum tables in the private SQLite TEMP namespace. Integrity, foreign-key, query and sort I/O are additional native activity. Actual TEMP size, allocated files/inodes and native read volume need controlled qualification. The runtime reserves its TEMP directory after monitor setup, whose registered flat native roots must already exist. Qualification must reconcile this order and account for named TEMP under the approved namespace. The fixture's disjoint native root does not supply that proof. A release must retain the existing checks and declared scope before using that path. |
| Monitor data and closing work | One setup stream and one worker stream with START, periodic observations nominally every 500 ms and FINAL. Allow up to 16,384 B and one original file per selected row, plus stream, directories and bounded closure/worker/terminal/control records. Provision at least `16,384 × rows + 28 × 8,192 B` and `2 × rows + 28` creations for the selected monitor limits, and retain the separate 256 MiB and 4,096-creation closure reserve. Each stream has writer readback, its growing-prefix check and one supervisor-tail verification with worker evidence. The finalizer adds one worker stream replay and rereads that stream's original-file membership. Each full stream pass charges up to 16,384 returned bytes and three read attempts per row, including the original EOF attempt, plus compact-stream EOF. The membership check adds up to 15,360 returned bytes and two attempts per worker original. EOF adds a call with zero returned bytes here. Kernel/process samples, stat and control reads are separate. Closure creates no catalogue reads beyond the opener. |
| Enforced resource boundaries | Keep the 256 MiB SQLite main ceiling for generated/other databases and 8 GiB stop for generated registered visible files. Keep the approved TEMP, memory, process, inode, watcher, clock and reserve limits. Count the independently registered original's already occupied blocks once through its separate role. Shared capacity needs fresh margins and reservations, including the existing 1.25 GiB and 4,096 inode prewrite floors. The runtime requires at least 6 GiB Slurm memory for RA-G1, and its selected DEVELOPMENT aggregate RSS stop is 5 GiB. Keep native and physical maxima `NOT_PROVEN`. |

For sizing sensitivity, illustrative end-to-end hashed logical rates
of 30, 60 and 120 MiB/s put four hashes at about 103, 51 and 26 minutes.
These rates are assumptions. The old producer's verified independent
reopening took 781.888 seconds and bundled a different hash path and
native checks. It is an observation of that job. For planning sensitivity
only, add 800 seconds for each of the two native passes and 300 seconds
for monitored setup, terminal checks and closure. Adding 25 percent
headroom gives approximately 168, 104 and 72 minutes at those three
rates. The slower case cannot fit the existing DEVELOPMENT local-preparation
policy ceilings of 7,200 s processing and 7,440 s scheduler time. The two
faster cases only fit the overall ceiling arithmetically. Given the
illustrative overhead and headroom, about 47.9 MiB/s is the minimum
arithmetic hash rate to fit processing before any additional prologue. Confirm fit
within the three phase deadlines, reserves, monitor and UTC validity
bounds. The selected policy caps are 14,410 monitor rows, 236,322,816 B
and 28,848 monitor creations, with four processes, 256 threads, five
Python roles, at most 256 utilities, at least 256 MiB closure reserve,
and zero attempts. Neither the assumed seconds nor the margin is a
measured upper bound. Obtain a representative bound on the selected 4 KiB hash
path and native verification, kernel cadence, temporary allocations,
tail I/O and phase clocks before fixing an allocation's wall time,
CPU count, storage or inode limits. Queue delay is separate and unknown.
The scope would be one controlled, zero-service catalogue-only attempt
covering setup, both verified opens and terminal release.

## Recovery

Reconcile the exact original attempt first. A valid supervisor success
with all original monitor/role/precharge evidence can be reused through
the authenticated historical opener. The returned success digest and exact pending context require a current independent terminal grant for later historical reuse. A report, pending marker, worker
return or matching catalogue alone leaves the scope incomplete.
Preserve partial evidence and permanent precharges. The existing
predecessor-success and authenticated counter-prefix gates still apply
to continuation. An interrupted or uncertain attempt remains incomplete
unless its own still-authorized supervisor finishes in scope with the
original evidence. A replacement needs the documented reason, a fresh
approved run identity and authority and cannot reclaim spent budget.
