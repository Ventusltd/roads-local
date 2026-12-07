# A02 exact-byte handoff procedure

The following operational sequence is intentionally separate from a national
download. An acquisition run produces two artifacts, one containing evidence
and one containing PBFs. Its run ID, attempt and head commit must be recorded
before an independently controlled consumer retrieves either artifact.
Do not fetch the most recent artifact by name alone. A retry of the same
workflow may have a different attempt number and a different source date.
Do not combine the receipt of one attempt with binary files from another.

Retrieve only the corresponding artifacts from the A02 workflow. Use the
GitHub run page to identify artifact IDs, then the authenticated GitHub CLI
in a trusted CI environment. Never print credentials, put credentials in
the source receipt, or commit PBF files to Git history. A03 must independently
check both actual PBF digests against pinned expected SHA-256 values from a
verified acquisition receipt or job log. A GitHub artifact archive digest
only describes the ZIP object, not the specific extracted source PBF.

For a hypothetical successful acquisition, where the actual SHA is obtained
from the exact run, the consumer sequence is:

    gh run download RUN_ID --repo Ventusltd/roads-local --name a02-national-receipts-RUN_ID-ATTEMPT --dir a02-evidence
    gh run download RUN_ID --repo Ventusltd/roads-local --name a02-national-pbf-RUN_ID-ATTEMPT --dir a02-work
    python acquisition/national/verify_handoff.py --root a02-work --evidence a02-evidence --expected-sha256 "$EXPECTED_SOURCE_SHA" --expected-road-sha256 "$EXPECTED_ROAD_SHA" --date "$SOURCE_DATE" --output consumer-verification.json
    osmium check-refs -r a02-work/uk-road-topology.osm.pbf

The placeholders are not actual evidence. No downstream acceptance is
authorised without a matching real acquisition. A03 may separately check
the producer's recorded class counts and source metadata with the same
Osmium tool or an independent PBF parser. Compare source object identities
and exact ordered references, not coordinate proximity. The consumer
verification reports receipt and byte agreement, not a legal attestation
or exhaustive real-world coverage guarantee.

The integration fixture includes four highway classes, one irrelevant
building, one dependency way without a highway tag, a barrier node,
bridge/tunnel layer tags, private and conditional pedestrian access,
one-way information and two restriction relations. It tests the actual
Osmium binary conversion rather than treating a fake HTTP payload as
a valid PBF. The negative case deliberately creates a missing node
reference; it must block. Tests require the actual Osmium binary in CI,
and the offline synthetic transport suite remains separate from this
real-format fixture. Fictional fixture receipts are temporary and never
offered to A03 as acquired national data.

A02's first branch push automatically starts one national acquisition.
Subsequent test-only pushes should not trigger a second multi-gigabyte
transfer while that job is active. The workflow uses job-level concurrency for the bulk transfer only, and an explicit
acquisition marker for future source-acquisition pushes, or an authorised
workflow dispatch once the workflow is registered on the default branch.
This is a resource-control decision, not a weakened test: every push still
runs the offline and actual-format tests. A skipped acquisition job on a
test-only change must be reported as skipped, not counted as a successful
national download. Inspect the original acquisition run separately and
compare source.py and audit.py blob identities before inheriting its result.

The remaining gap is durable national source retention. GitHub Actions
artifacts have a finite lifetime and are not automatically an anonymous
HTTPS data product. If bulk acquisition succeeds, agree with A03 on central
durable storage and verified partition publication before the artifact
expires. If the same host remains inaccessible, preserve the exact error
and consider a verified permitted alternative with its own geographic
boundary, source date and checksum; do not evade an access restriction or
combine incompatible snapshots. One successful bounded A01 tile may
continue the native integration programme while the national source
remains explicitly blocked. No live pointer is touched by this work.
