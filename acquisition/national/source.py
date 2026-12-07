"""A02: one versioned UK source, never a browser download.

All transfer state is local to the acquisition workspace. A file is handed to
downstream engineering only after the publisher's checksum and our SHA-256
agree with a complete byte stream. The original PBF remains authoritative.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import socket
import time
import urllib.error
import urllib.parse
import urllib.request

HOST = "download.geofabrik.de"
PAGE = "https://download.geofabrik.de/europe/united-kingdom/"
NATIONS = ["England", "Scotland", "Wales", "Northern Ireland"]
LICENCE = "https://www.openstreetmap.org/copyright"
DEFAULT_DATE = "261206"
CHUNK = 1024 * 1024
MAX_BYTES = 8 * 1024**3
USER_AGENT = "Ventus-CC001-A02/1.0 (national OSM acquisition; one sequential transfer)"


class AcquisitionError(RuntimeError):
    """A source cannot yet be admitted to the handoff."""


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True, ensure_ascii=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def source_url(date):
    # The official index lists dated files, which prevents midnight rotation
    # of the latest alias from mixing two different snapshots during resume.
    if not re.fullmatch(r"[0-9]{6}", date):
        raise AcquisitionError("date must be YYMMDD")
    parsed = dt.datetime.strptime(date, "%y%m%d").date()
    if parsed > dt.datetime.now(dt.timezone.utc).date():
        raise AcquisitionError("future snapshot date")
    return PAGE + "united-kingdom-" + date + ".osm.pbf"


def check_url(url):
    parsed = urllib.parse.urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname != HOST
            or parsed.username or parsed.password or parsed.port not in (None, 443)
            or parsed.fragment or parsed.query
            or not parsed.path.startswith("/europe/")):
        raise AcquisitionError("unapproved provider URL")
    return url


class ProviderRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        check_url(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class Transport:
    def __init__(self, timeout=40):
        self.timeout = timeout
        self.opener = urllib.request.build_opener(ProviderRedirect())

    def get(self, url, headers=None):
        check_url(url)
        h = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
        h.update(headers or {})
        response = self.opener.open(urllib.request.Request(url, headers=h),
                                    timeout=self.timeout)
        try:
            check_url(response.geturl())
        except Exception:
            response.close()
            raise
        return response


def parse_md5(payload, filename):
    # Sidecars may contain just the digest or a standard md5sum record.
    # Reject mismatched filenames, multiple lines and non-hexadecimal values.
    if len(payload) > 512:
        raise AcquisitionError("checksum sidecar exceeds limit")
    try:
        line = payload.decode("ascii").strip()
    except UnicodeDecodeError as exc:
        raise AcquisitionError("non-ASCII checksum") from exc
    match = re.fullmatch(r"([0-9a-fA-F]{32})(?:[ \t]+[*]?([A-Za-z0-9._-]+))?", line)
    if not match or (match[2] and match[2] != filename):
        raise AcquisitionError("invalid or mismatched provider checksum")
    return match[1].lower()


def checksums(path):
    # MD5 is an upstream consistency check, not a security signature.
    # SHA-256 is the immutable byte identity supplied to A03.
    md5 = hashlib.md5(usedforsecurity=False)
    sha = hashlib.sha256()
    count = 0
    with Path(path).open("rb") as stream:
        while block := stream.read(CHUNK):
            count += len(block)
            md5.update(block)
            sha.update(block)
    return {"bytes": count, "md5": md5.hexdigest(), "sha256": sha.hexdigest()}


def positive_length(headers):
    raw = headers.get("Content-Length")
    if raw is None or not re.fullmatch(r"[0-9]+", raw):
        raise AcquisitionError("missing or invalid Content-Length")
    n = int(raw)
    if not 0 < n <= MAX_BYTES:
        raise AcquisitionError("source length outside acquisition budget")
    return n


def validator(headers):
    etag = headers.get("ETag")
    if etag and re.fullmatch(r'"[^"\r\n]+"', etag):
        return {"kind": "ETag", "value": etag}
    # A dated resource plus the pinned MD5 still gates the final file.
    # Last-Modified is weaker than a strong ETag, but can support If-Range.
    modified = headers.get("Last-Modified")
    if modified and "\r" not in modified and "\n" not in modified:
        return {"kind": "Last-Modified", "value": modified}
    return None


def parse_range(value, start, length, total):
    match = re.fullmatch(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)", value or "")
    if not match:
        raise AcquisitionError("malformed Content-Range")
    first, last, size = map(int, match.groups())
    if (first != start or last < first or last >= size or size != total
            or last - first + 1 != length):
        raise AcquisitionError("range does not match saved source")
    return last


def read_state(path):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def usable_state(meta, url, digest, size):
    v = meta.get("validator")
    return (meta.get("url") == url and meta.get("md5") == digest
            and type(meta.get("total")) is int
            and 0 < size <= meta["total"] <= MAX_BYTES
            and isinstance(v, dict)
            and v.get("kind") in ("ETag", "Last-Modified")
            and isinstance(v.get("value"), str)
            and bool(v["value"]) and "\r" not in v["value"] and "\n" not in v["value"])


def discard_partial(part, state):
    part.unlink(missing_ok=True)
    state.unlink(missing_ok=True)


def consume(response, path, mode, limit):
    remaining = limit
    with path.open(mode) as stream:
        try:
            while remaining:
                block = response.read(min(CHUNK, remaining))
                if not block:
                    raise AcquisitionError("source ended before declared length")
                if len(block) > remaining:
                    raise AcquisitionError("response exceeds declared length")
                stream.write(block)
                remaining -= len(block)
            # HTTP libraries may already frame the response at Content-Length.
            if response.read(1):
                raise AcquisitionError("unexpected trailing response bytes")
        finally:
            stream.flush()
            os.fsync(stream.fileno())


def transfer_once(transport, url, digest, directory):
    part = directory / "uk.osm.pbf.part"
    state = directory / "transfer-state.json"
    size = part.stat().st_size if part.exists() else 0
    meta = read_state(state)
    if size and not usable_state(meta, url, digest, size):
        discard_partial(part, state)
        size = 0
        meta = {}
    if size and size == meta["total"]:
        # Recover after interruption between the final flush and validation.
        return meta
    headers = {}
    if size:
        headers = {"Range": f"bytes={size}-", "If-Range": meta["validator"]["value"]}
    with transport.get(url, headers) as response:
        status = response.status
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise AcquisitionError("encoded response cannot be resumed safely")
        length = positive_length(response.headers)
        identity = validator(response.headers)
        if status == 206:
            if not size or identity != meta["validator"]:
                discard_partial(part, state)
                raise AcquisitionError("partial response without matching validator")
            parse_range(response.headers.get("Content-Range"), size, length, meta["total"])
            if shutil.disk_usage(directory).free < length + 64 * CHUNK:
                raise AcquisitionError("insufficient workspace disk for remaining download")
            consume(response, part, "ab", length)
        elif status == 200:
            # A server may ignore Range or indicate a changed object via 200.
            # Never append an entire representation to a previous partial file.
            if response.headers.get("Content-Range"):
                raise AcquisitionError("unexpected Content-Range on full response")
            if shutil.disk_usage(directory).free + size < length + 64 * CHUNK:
                raise AcquisitionError("insufficient workspace disk for full download")
            discard_partial(part, state)
            meta = {"url": url, "md5": digest, "total": length, "validator": identity}
            atomic_json(state, meta)
            consume(response, part, "wb", length)
        else:
            raise AcquisitionError(f"unexpected HTTP status {status}")
    if part.stat().st_size != meta["total"]:
        raise AcquisitionError("partial transfer; resume required")
    return meta


def bounded_get(transport, url, maximum):
    with transport.get(url) as response:
        if response.status != 200:
            raise AcquisitionError(f"auxiliary HTTP status {response.status}")
        payload = response.read(maximum + 1)
    if len(payload) > maximum:
        raise AcquisitionError("auxiliary response exceeds limit")
    return payload


def acquire(date, workspace, evidence, attempts=3, transport=None, sleep=time.sleep):
    workspace, evidence = Path(workspace), Path(evidence)
    workspace.mkdir(parents=True, exist_ok=True)
    evidence.mkdir(parents=True, exist_ok=True)
    url = source_url(date)
    transport = transport or Transport()
    filename = url.rsplit("/", 1)[-1]
    destination = workspace / "uk.osm.pbf"
    part = workspace / "uk.osm.pbf.part"
    state = workspace / "transfer-state.json"
    receipt = {"schema": "cc001.a02.source.v1", "status": "IN_PROGRESS",
               "provider": "Geofabrik", "provider_index": PAGE, "source_url": url,
               "source_date_label": date, "started_utc": utc(),
               "provider_declared_nations": NATIONS, "licence": "ODbL-1.0",
               "attribution": "© OpenStreetMap contributors", "licence_url": LICENCE,
               "known_exclusions": ["Isle of Man", "Channel Islands", "overseas territories",
                                   "contributor usernames, user IDs and changeset IDs"],
               "coverage_claim": "provider-declared geographic extract; no field completeness claim",
               "attempts": []}
    path = evidence / "source-receipt.json"
    atomic_json(path, receipt)
    if not 1 <= attempts <= 5:
        raise AcquisitionError("attempt limit must be 1 through 5")
    for number in range(1, attempts + 1):
        event = {"number": number, "started_utc": utc()}
        receipt["attempts"].append(event)
        try:
            raw_md5 = bounded_get(transport, url + ".md5", 512)
            expected = parse_md5(raw_md5, filename)
            (evidence / "upstream.md5").write_bytes(raw_md5)
            receipt["upstream_md5"] = expected
            if destination.exists():
                actual = checksums(destination)
                if actual["md5"] != expected:
                    raise AcquisitionError("existing final source has different checksum; preserve and use a new workspace")
                event["mode"] = "verified-existing"
            else:
                meta = transfer_once(transport, url, expected, workspace)
                actual = checksums(part)
                if actual["bytes"] != meta["total"] or actual["md5"] != expected:
                    discard_partial(part, state)
                    raise AcquisitionError("complete file failed provider checksum")
                # Pin the provider digest again after transfer. Do not admit a
                # file when even its dated URL was changed during acquisition.
                if parse_md5(bounded_get(transport, url + ".md5", 512), filename) != expected:
                    discard_partial(part, state)
                    raise AcquisitionError("provider checksum changed during acquisition")
                part.replace(destination)
                state.unlink(missing_ok=True)
                event["mode"] = "downloaded"
            receipt.update(actual, status="SOURCE_BYTES_VERIFIED", completed_utc=utc(),
                           local_filename=destination.name)
            event["status"] = "PASS"
            atomic_json(path, receipt)
            return receipt
        except (AcquisitionError, OSError, http.client.HTTPException, urllib.error.URLError) as exc:
            event.update(status="FAIL", error_type=type(exc).__name__,
                         error=str(exc)[:1000], finished_utc=utc(),
                         partial_bytes=part.stat().st_size if part.exists() else 0)
            atomic_json(path, receipt)
            if number < attempts:
                sleep(min(2 ** number, 8))
    receipt.update(status="BLOCKED", completed_utc=utc())
    atomic_json(path, receipt)
    raise AcquisitionError("national source not acquired; inspect source-receipt.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default=DEFAULT_DATE)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--attempts", type=int, default=3)
    args = parser.parse_args()
    try:
        result = acquire(args.date, args.workspace, args.evidence, args.attempts)
    except (AcquisitionError, ValueError) as exc:
        parser.exit(1, f"A02 BLOCKED: {exc}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
