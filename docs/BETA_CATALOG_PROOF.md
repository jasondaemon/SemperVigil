# Private beta catalog proof

> **Historical or compatibility notes.** The recorded workflow uses an earlier renderer. For current production builds and activation, see [Build and publication](BUILD_PIPELINE.md).

The retained Builder overlay is disabled by default. With
`SV_BETA_PRIVATE_PROOF=1` for an ordinary Event-enabled publication, the
existing activation loop supplies the already-validated packet bytes and
public detail hashes. Capture uses the normal build lock and the existing
source-maintenance convention. It does not start a job or take new locks.
The captured report shape must already have settled publication/order
metadata. An activation that changes a report may therefore produce a proof
on the first subsequent ordinary build with stable projections.

Capture compares the complete rendered breach JSON set with the generated
public filing projections and checks shared report hero bytes against their
existing ready receipts. The explicitly audited, markerless Prism projection
has a fixed approved packet hash and its published image comes from the
accepted section row and release-local bytes. A changed legacy packet
requires independent source/claim/artwork requalification before updating
the pin. No mutable packet is reread after activation for a versioned report.

Only after ordinary settlement succeeds can the retained shell atomically
rename the complete private proof into
`/data/hugo_build_configs/beta-catalog-proofs/<generation>/`. A failed capture
or finalization warns and leaves canonical publishing alone. The directory
is outside the public root and includes the accepted packets, served
inventory, optional legacy map, settlement receipt and `proof.json`. The
ordinary job log emits the proof SHA-256 separately. Retain only the two
latest completed private proof bundles.

For isolated qualification, use the exact overlay image and the current
site repository's `codex/cybernews-beta-settled-catalog` branch. Require a
valid settled generation and both existing publisher/source locks. Pass the
captured inventory, packet directory and independently logged proof digest
to `tools.beta.settled_catalog`. Compare the entire notice set and verify
Vanguard, PQC and eligible legacy Prism detail, citations, byline/timeline
and artwork. Verify changed or missing input cannot replace the output.
Feed only the exact exported catalog digest and generation into the beta
publisher. Full-corpus browser qualification and public beta activation are
separate steps from the Publisher release.

Production deployment, when approved, is a single retained Builder image
CAS, using the verified incumbent digest and preimages. Enable the proof flag
for one ordinary settlement, verify the previous build behavior and new
private output, then restore the flag to its prior value. The inverse
restores only that Builder image and the original flag. Do not repoint the
site, change other workers, or activate public beta as part of this change.
