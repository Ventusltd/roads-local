# CC001-ROAD-A02 national source acquisition

A02 owns this namespace and its dedicated workflow. A01 retains the Overpass
repair and A03 retains the DuckDB/Parquet publication pipeline. This is an
isolated acquisition candidate, not a replacement map, route solver, browser
runtime or release. The canonical coordination channel is Neural Link #135.

## Source decision

The official Geofabrik United Kingdom listing
https://download.geofabrik.de/europe/united-kingdom/ explicitly includes Great
Britain and Northern Ireland, excludes the Isle of Man and Channel Islands,
and lists a dated 2026-12-06 PBF and its MD5 sidecar. At the inspection it
reported approximately 2.1 GB. That is a provider estimate, not measured
download bytes. The dated source is chosen instead of a moving latest alias
to make resumed transfers reproducible. No arbitrary mirror or restricted
metadata endpoint is used. The source may be unavailable on hosted runners;
the actual network run, not the public index, decides this.

The prior failed job
https://github.com/Ventusltd/roads-local/actions/runs/47918405567/job/146974492364
showed curl exit 7 (primary host connection) and exit 6 (alternate host
resolution), before any PBF was received. Existing filtering tests did not
establish download success. That workflow deleted partial downloads between
providers; the new acquisition retains partial bytes only when a dated URL,
provider checksum, expected length and usable validator match. It does not
pretend to have repaired runner networking. Three bounded attempts, one
sequential transfer, no flood of Overpass calls.

The historical national-road reference manifest is retained at
https://github.com/Ventusltd/roads-national/blob/946820056b9ebddab80e8515d7f911335e3dde90/manifest.json.
Its 311731 display rows and 55594942 compressed bytes are not OSM node/way
counts and do not establish navigable junctions. The candidate retains all
highway classes in one original source and one derived topology product,
without duplicating those published display assets. A03 may derive views
from that shared topology. No classification is silently converted to a UK
signed road number, and access eligibility remains A05's responsibility.

## Execute

From the repository root, with Python 3.12 and osmium-tool installed:

    PYTHONPATH=acquisition/national python -m unittest discover -s acquisition/national -v
    python acquisition/national/source.py --date 261206 --workspace a02-work --evidence a02-evidence
    python acquisition/national/audit.py --workspace a02-work --evidence a02-evidence

Keep the same workspace to resume interrupted transfers. On a runner that
has lost its workspace the next attempt is a new transfer; this candidate
does not falsely promise cross-run persistence. The partial file is not a
published asset. The verified final PBF is never overwritten when it differs
from the selected provider checksum. Use a separate workspace for each
source date. Do not set a daily schedule until durable upstream retention
and downstream reuse are agreed.

The hosted workflow first runs offline transport controls. Only then does it
attempt the full national download, followed by an Osmium audit. Both source
and derivative may be large. The workflow has a 90-minute acquisition limit,
read-only repository permissions and no release step. Receipts and verified
bytes are retained as run-specific artifacts for 30 days when available.
The artifact expiry and access restrictions must be carried in the handoff.
This is not permanent public HTTPS publication; A03 owns that separately.
Do not put multi-gigabyte binaries in Git history.

## Receipt and swarm handoff

A03: require source-receipt.json status SOURCE_BYTES_VERIFIED, exact bytes,
SHA-256, publisher MD5, source date label, provider URL, declared geographic
coverage, licensing and acquisition evidence. Independently rehash the
actual PBF. source-info.json retains Osmium's original header and extended
counts; distinguish source timestamp from acquisition timestamp and the date
in the filename. road-source-receipt.json describes the derivative and its
class counts. Only ROAD_SOURCE_VERIFIED is a successful topology audit.
The original is still the authoritative byte stream. A blocked audit may
retain the original for diagnostics; never promote incomplete relations as
a valid graph. The full PBF can contain non-road objects, including mapped
buildings and boundaries; the derivative is filtered with Osmium, not by
reconstructing topology from GeoJSON. Preserve ordered references, original
IDs and all retained tags. Any additional typed extraction is a downstream
operation with its own source linkage.

A05: the derivative includes all highway ways and restriction relations plus
their referenced objects. It does not remove private ways, barriers,
motorways, or conditional access, because those are routing policy inputs.
Do not infer a legal right of access from the mere presence of a highway
tag. Do not join two ways because their rendered lines cross. Preserve
relation member roles and node IDs as strings when serialising to JS.
Osmium check-refs with relation checking is an explicit gate; national
extract boundary omissions can cause a block and require a scoped repair,
not automatic graph admission.

A03/A04: the UK source uses WGS84 coordinates. EPSG:27700 is the established
GB partition system. Northern Ireland projection and boundary semantics
require explicit agreement (Irish Transverse Mercator EPSG:2157 is a
candidate, not an adopted partition contract). Do not silently map NI into
the GB schema, or declare NI covered simply because a tile index exists.
The raw national file never belongs in GridAtlas browser memory. Partition
and deliver through the existing shared memory architecture.

A01: the real West London physical tile is a separate acquisition receipt.
Do not mix it silently with a differently dated national snapshot. Use
its current verified artifact for bounded integration without waiting for
bulk completion, retaining its own revision and provenance.

A06: integrate only the verified manifest and admitted partition interfaces.
The acquisition workflow does not touch the native map, GPS, compass,
SatNav, existing controls or production pointer. No production promotion
or independent acceptance is authorised.

## Evidence classification and failure policy

The test suite uses synthetic byte payloads, not real PBF, and fake HTTP
responses. It exercises resume, checksum rejection, changed validators,
malformed range, stale state, reuse, and blocked network errors. The hosted
acquisition is separate. A source receipt reporting a network failure is
evidence of a failed transfer, not national coverage. A successful transfer
does not establish a successful topology audit. A successful audit does not
establish geographic completeness beyond the provider declaration, published
partition integrity, routing eligibility, or working browser navigation.
Only the complete downstream evidence chain can support those claims.

OpenStreetMap contributors, ODbL 1.0:
https://www.openstreetmap.org/copyright
Geofabrik public extracts omit specified contributor personal metadata:
https://www.geofabrik.de/data/download.html
No personal GPS trace, private source, API credential or device data belongs
in the acquisition evidence or Neural Link.

