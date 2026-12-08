"""Rewrite the vendored intermediate bundle from the CCADB (#298).

    uv run python -m scripts.refresh_intermediates [--output PATH]

Downloads Mozilla's intermediate report, the intermediates Mozilla's root program
discloses (certifi is Mozilla's root store, so these are the ones that can chain to
its anchors), checks every row, and writes ``src/worker/certs/mozilla-intermediates.pem``
sorted by SHA-256 so a refresh diffs certificate by certificate. Run by hand and
reviewed as a PR: the AIA completer covers what goes stale in between.

**One bad row refuses the whole report.** A bundle with a hole in it loads exactly
like a complete one, and the hole surfaces months later as one origin's verify failure.
A row is bad if its PEM does not parse, its ``SHA256`` column does not match, it is not
``CA:TRUE``, or it has expired.

**A self-signed row is dropped, never loaded, and named in the output.** In a verify
store a self-signed certificate is a trust *anchor*, not an intermediate. Mozilla's
report held four on 2026-12-08 (two Microsec e-Szigno, SSL.com EV Root RSA R2,
TunTrust), none of them in certifi: loaded as-is they would have widened the anchors.
Dropped rather than refused, because they are legitimately in the report.
"""

from __future__ import annotations

import argparse
import csv
import datetime
import hashlib
import io
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.serialization import Encoding

from src.worker.tls import BUNDLE_PATH

SOURCE = "https://ccadb.my.salesforce-sites.com/mozilla/MozillaIntermediateCertsCSVReport"
_REQUIRED = ("SHA256", "PEM")


@dataclass
class Report:
    """The report's intermediates, and the self-signed rows left out of them."""

    certs: list[x509.Certificate] = field(default_factory=list)
    dropped: list[str] = field(default_factory=list)


def parse_report(text: str, *, now: datetime.datetime) -> Report:
    """Every row's certificate, or ``ValueError`` naming the first bad row (1-based, data rows)."""
    csv.field_size_limit(sys.maxsize)
    reader = csv.DictReader(io.StringIO(text, newline=""))
    missing = [c for c in _REQUIRED if c not in (reader.fieldnames or ())]
    if missing:
        raise ValueError(f"the report has no {', '.join(missing)} column: {reader.fieldnames}")
    parsed = Report()
    for number, row in enumerate(reader, start=1):
        try:
            cert = _checked(row, now)
        except ValueError as exc:
            raise ValueError(f"row {number} ({row.get('Subject', '?')}): {exc}") from exc
        if cert.issuer == cert.subject:
            parsed.dropped.append(cert.subject.rfc4514_string())
        else:
            parsed.certs.append(cert)
    if not parsed.certs:
        raise ValueError("the report holds no certificates")
    return parsed


def _checked(row: dict[str, str], now: datetime.datetime) -> x509.Certificate:
    cert = x509.load_pem_x509_certificate(row["PEM"].encode("ascii"))
    fingerprint = cert.fingerprint(hashes.SHA256()).hex().upper()
    if fingerprint != row["SHA256"].strip().upper():
        raise ValueError(f"SHA256 column {row['SHA256']} does not match the PEM ({fingerprint})")
    try:
        ca = cert.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
    except x509.ExtensionNotFound:
        ca = False
    if not ca:
        raise ValueError("not a CA certificate")
    if cert.not_valid_after_utc <= now:
        raise ValueError(f"expired {cert.not_valid_after_utc.isoformat()}")
    return cert


def render_bundle(
    certs: Sequence[x509.Certificate],
    *,
    source: str,
    retrieved: datetime.datetime,
    report: str,
) -> str:
    """The bundle: a provenance header, then each PEM, sorted by SHA-256."""
    ordered = sorted(certs, key=lambda c: c.fingerprint(hashes.SHA256()))
    header = [
        "# Mozilla's intermediate CA certificates, from the CCADB (#298).",
        "# Written by scripts/refresh_intermediates.py; never edit by hand.",
        f"# source: {source}",
        f"# retrieved: {retrieved.astimezone(datetime.UTC).isoformat().replace('+00:00', 'Z')}",
        f"# certificates: {len(ordered)}",
        f"# report-sha256: {hashlib.sha256(report.encode()).hexdigest()}",
    ]
    body = "".join(c.public_bytes(Encoding.PEM).decode("ascii") for c in ordered)
    return "\n".join(header) + "\n" + body


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, default=BUNDLE_PATH)
    parser.add_argument("--source", default=SOURCE)
    args = parser.parse_args(argv)

    response = httpx.get(args.source, timeout=120, follow_redirects=True)
    response.raise_for_status()
    now = datetime.datetime.now(datetime.UTC)
    parsed = parse_report(response.text, now=now)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        render_bundle(parsed.certs, source=args.source, retrieved=now, report=response.text),
        encoding="ascii",
    )
    print(f"{args.output}: {len(parsed.certs)} certificates from {args.source}")
    for subject in parsed.dropped:
        print(f"  dropped, self-signed (an anchor, not an intermediate): {subject}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
