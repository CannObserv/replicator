"""The fetch client's trust store (#298): certifi's roots, plus Mozilla's intermediates.

An origin that leaves an intermediate out of its chain fails verification on every
fetch, though a browser loads it: Firefox ships the CCADB's disclosed intermediates,
and Chrome follows the leaf's AIA URL. This module is the first half for the HTTP
path, a vendored bundle loaded into the one ``SSLContext`` the fetch transport uses.

**The anchors stay certifi's.** An intermediate in the store only helps *build* a
chain: ``VERIFY_X509_PARTIAL_CHAIN`` stays off, so the chain must still end at a
self-signed root that certifi holds. An intermediate alone verifies nothing
(measured: code 2, "unable to get issuer certificate").

The bundle is ``certs/mozilla-intermediates.pem``, written by
``scripts/refresh_intermediates.py`` and never edited by hand. Its ``#`` header is
the provenance; OpenSSL's PEM reader skips anything outside the BEGIN/END lines.
"""

import datetime
import functools
import ssl
from dataclasses import dataclass
from pathlib import Path

import certifi
from cryptography import x509

BUNDLE_PATH = Path(__file__).parent / "certs" / "mozilla-intermediates.pem"

# The header's keys, in the order ``scripts/refresh_intermediates.py`` writes them.
_SOURCE, _RETRIEVED, _COUNT, _REPORT_SHA256 = "source", "retrieved", "certificates", "report-sha256"


@dataclass(frozen=True)
class BundleHeader:
    """Where the bundle came from, and when."""

    source: str
    retrieved: datetime.datetime
    count: int
    report_sha256: str


def read_bundle_header(path: Path) -> BundleHeader:
    """The ``# key: value`` lines before the first certificate."""
    fields: dict[str, str] = {}
    with path.open(encoding="ascii") as bundle:
        for line in bundle:
            if not line.startswith("#"):
                break
            key, sep, value = line[1:].partition(":")
            if sep:
                fields[key.strip()] = value.strip()
    try:
        return BundleHeader(
            source=fields[_SOURCE],
            retrieved=datetime.datetime.fromisoformat(fields[_RETRIEVED]),
            count=int(fields[_COUNT]),
            report_sha256=fields[_REPORT_SHA256],
        )
    except (KeyError, ValueError) as exc:
        raise ValueError(f"{path}: the bundle's header is incomplete or malformed: {exc}") from exc


def build_verify_context(bundle: Path = BUNDLE_PATH) -> ssl.SSLContext:
    """certifi's roots plus ``bundle``'s intermediates, in one client context.

    **A missing or inconsistent bundle stops the build**, so the worker does not start
    — the blocked-CIDR table's rule, not a silent fallback to certifi alone that would
    reopen #296's failure for every origin the bundle exists to cover. The count is
    checked against the header by parsing, not by the store's statistics, which would
    miscount a certificate certifi already holds. **A self-signed certificate is
    refused too**: in the store it would be an anchor certifi never granted. The
    refresh script drops them; this is the check behind it.

    Built once, at boot: loading ~1700 certificates takes ~0.64 s and ~12 MiB
    (measured, #298). The context is shared with the AIA chain completer, which adds
    to it at runtime.
    """
    header = read_bundle_header(bundle)
    data = bundle.read_text(encoding="ascii")
    certs = x509.load_pem_x509_certificates(data.encode("ascii"))
    if len(certs) != header.count:
        raise ValueError(
            f"{bundle}: the header declares {header.count} certificates, "
            f"the file holds {len(certs)}"
        )
    anchors = [c.subject.rfc4514_string() for c in certs if c.issuer == c.subject]
    if anchors:
        raise ValueError(
            f"{bundle}: holds self-signed certificates, which the store would trust as "
            f"anchors: {anchors}"
        )
    context = ssl.create_default_context(cafile=certifi.where())
    context.load_verify_locations(cadata=data)
    return context


@functools.cache
def verify_context() -> ssl.SSLContext:
    """The worker's one verify context: :func:`build_verify_context` over the vendored bundle.

    One per process, by design rather than as an optimisation: the fetch transport and
    the AIA completer must share it, so a certificate the completer learns is the one
    the next handshake uses. Cached, so ``run()`` builds it once however often a test
    calls it.
    """
    return build_verify_context()
