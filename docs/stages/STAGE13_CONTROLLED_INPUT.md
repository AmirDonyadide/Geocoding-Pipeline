# Stage 13 controlled-input pre-admission

This offline preparation adds no scientific decision or real execution release.
The shared `scoring_v01/controlled_input.py` metadata checks run in the actual
synthetic `FinalProjection.admit` consumer. DEVELOPMENT decoding remains disabled
in registered scoring, the original-trace join and Stage 14.

## Contract

`FinalMetadataPins` contains caller-supplied scope, final Stage 12 manifest hash,
owner N-decision hash, retrieval profile hash and integer N. The caller must take
these pins from independently reviewed records, never derive expected hashes
from the artifact being checked. `validate_final_metadata` accepts metadata
already available in memory. It checks the following evidence.

- exact final-role projection and matching scope across manifest, catalogue and
  lineage. Calibration and HOLDOUT scopes fail.
- external manifest, N-decision and profile pins, the exact Stage 12 catalogue
  binding digest, integer N and its unchanged retrieval-policy identity.
- exact integer request counts, complete requests, zero failures/unprocessed
  requests, nonnegative source/map counts and unchanged accepted DEVELOPMENT
  Stage 11 catalogue pins and population.
- the complete lineage binding schema and its digest, including accepted input
  and interpretation identities.

`validate_stage12a_acceptance` checks the existing owner-acceptance and completion
record shapes against independent owner/completion/catalogue digests. It verifies
ACCEPTED, COMPLETION_EVIDENCE_VERIFIED and consistent scope. Digest agreement is
not an authorization grant. The existing Stage 12A admission implementation must
still verify the permission record, completion originals, physical registration
and resource limits before opening the registered catalogue.

Neither helper replaces full B2 reopening. That reopener and the existing scoring
stream verify response hashes, original ranks, representations, request totality,
complete source links, Stage 10/11 lineage, original text, and sealed publication.
Pure metadata validation proves none of those row-level properties by itself.
Counts mean logical records or semantic requests. There is no time conversion,
coordinate conversion, inferred precision or change to company-metadata policy.

## Guard and future integration

`pre_admit_controlled_input` invokes the shared Goethe-NHR SLURM guard before
validating pins, and then always raises `STAGE13_DEVELOPMENT_RELEASE_UNISSUED`.
It accepts no paths, callbacks, environment override or synthetic fallback.
Passing the site guard cannot issue input authority.

A future separately authorized implementation must use independent owner pins,
open Stage 12A through its registered-original permission/resource checks, fully
reopen the selected final B2 publication, run these shared metadata checks, and
retain full original-line joins and score/Stage 14 replay. Activating those paths
requires separate input authority and a reviewed release.

Synthetic tests exercise common SYNTHETIC and DEVELOPMENT-shaped metadata, owner
and count mismatches, lineage tampering, replay without mutation, and guard order.
DEVELOPMENT-shaped values use invented metadata only. No protected artifact was
opened. Production filesystem behavior, record volumes, real permission records
and real response compatibility remain untested.

See the [Goethe-NHR batch instructions](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs)
at revision `4f07b57080947b0a0ce086adae318adf57ba25f5`. No cluster action is in scope.
