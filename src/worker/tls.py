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

The second half is :class:`ChainCompleter`: when a chain is still incomplete (an
intermediate newer than the bundle), it follows the leaf's AIA ``CA Issuers`` URL, as
Chrome does, and adds what it finds to the same context.
"""

import asyncio
import contextlib
import datetime
import functools
import ssl
import time
import warnings
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Self

import certifi
import httpx
from cryptography import x509
from cryptography.hazmat.primitives.serialization import Encoding, pkcs7
from cryptography.x509.oid import AuthorityInformationAccessOID

from src.core.logging import get_logger
from src.worker.egress import (
    BodyCeilingTransport,
    DestinationGuard,
    GuardedTransport,
    Network,
    blocked_networks,
    never_storing_cookies,
)

logger = get_logger(__name__)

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


# --------------------------------------------------------------------------- AIA

# The verify codes an intermediate can fix: 20, "unable to get local issuer
# certificate" (the leaf's issuer is unknown: leg.wa.gov), and 2, "unable to get
# issuer certificate" (an intermediate's issuer is: incomplete-chain.badssl.com after
# its first level). Expired (10), self-signed (18), untrusted root (19) and a hostname
# mismatch (62) are never chased: no intermediate fixes them.
CHAIN_CODES = frozenset({2, 20})

# The walk's bounds (#298 design, decision 2). Depth 2 was the deepest measured.
MAX_DEPTH = 3
MAX_ISSUER_BYTES = 64 * 1024
MAX_LEARNED = 256
NEGATIVE_TTL_SECONDS = 3600.0
TIMEOUT_SECONDS = 10.0

LeafReader = Callable[[str, int], Awaitable[bytes]]


class _Unusable(Exception):
    """What an AIA URL served can't complete this chain."""


class ChainCompleter:
    """Complete an incomplete chain from the leaf's AIA URLs, into a shared context (#298).

    **Trust is unchanged**: what this adds is what the origin could have sent in its own
    handshake, an intermediate that only helps build a chain still ending at a certifi
    root. Three refusals hold that: a certificate must have *signed* the child (its
    signature verifies), be ``CA:TRUE`` and currently valid, and **never be self-signed**
    — in a verify store a self-signed certificate is an anchor, so a hostile origin
    serving one at its AIA URL would plant one.

    **Egress is new, and bounded like a redirect hop**: the URL is one the origin's
    certificate names, fetched through the same destination guard, GET only, at most
    64 KiB, no credentials, no cookies, nothing stored. The leaf itself is read over a
    verification-free handshake to an address the guard vetted, and nothing else is
    sent. The browser path already does both, through its SOCKS guard (measured,
    #298).

    **Memory only** (the charter's in-memory derived state): learned certificates live
    in the context until the process ends, capped at :data:`MAX_LEARNED`; a URL that
    failed is not asked again for :data:`NEGATIVE_TTL_SECONDS`.

    **Best effort.** Any failure is logged once and the walk ends with what it has;
    the caller's verify failure then stands (#296's ceiling). Cancellation propagates.
    """

    def __init__(
        self,
        context: ssl.SSLContext,
        *,
        blocked: tuple[Network, ...] | None,
        read_leaf: LeafReader | None = None,
        max_learned: int = MAX_LEARNED,
        negative_ttl_seconds: float = NEGATIVE_TTL_SECONDS,
        timeout_seconds: float = TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        networks = blocked_networks(None) if blocked is None else blocked
        self._context = context
        self._guard = DestinationGuard(blocked=networks)
        self._client = httpx.AsyncClient(
            transport=GuardedTransport(
                BodyCeilingTransport(
                    httpx.AsyncHTTPTransport(verify=context), max_bytes=MAX_ISSUER_BYTES
                ),
                blocked=networks,
            ),
            cookies=never_storing_cookies(),
            follow_redirects=True,
            timeout=timeout_seconds,
        )
        self._read_leaf = read_leaf or self._handshake_for_leaf
        self._max_learned = max_learned
        self._negative_ttl = negative_ttl_seconds
        self._timeout = timeout_seconds
        self._clock = clock
        self._known = _store_subjects(context)
        self._learned = 0
        self._failed: dict[str, float] = {}

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def complete(self, host: str, port: int) -> int:
        """Learn what ``host:port``'s chain is missing; how many certificates were added."""
        try:
            cert = x509.load_der_x509_certificate(await self._read_leaf(host, port))
        except Exception as exc:  # best effort: the verify failure stands
            _could_not(host, f"the leaf could not be read: {type(exc).__name__}: {exc}")
            return 0
        learned = 0
        try:
            for _ in range(MAX_DEPTH):
                if cert.issuer in self._known:
                    return learned
                if self._learned >= self._max_learned:
                    _could_not(
                        host, f"the learned-certificate cap ({self._max_learned}) is reached"
                    )
                    return learned
                issuer = await self._issuer_of(cert, host)
                if issuer is None:
                    return learned
                self._context.load_verify_locations(cadata=issuer.public_bytes(Encoding.DER))
                self._known.add(issuer.subject)
                self._learned += 1
                learned += 1
                cert = issuer
        except ValueError as exc:  # parsed lazily: a leaf can load, then refuse a field (#311)
            _could_not(host, f"the leaf could not be parsed: {type(exc).__name__}: {exc}")
        return learned

    async def _issuer_of(self, child: x509.Certificate, host: str) -> x509.Certificate | None:
        """The first of ``child``'s AIA URLs that serves a certificate fit to add."""
        urls = _ca_issuer_urls(child)
        if not urls:
            _could_not(host, f"{child.subject.rfc4514_string()} names no http(s) CA Issuers URL")
            return None
        for url in urls:
            if self._failed.get(url, float("-inf")) > self._clock():
                continue
            try:
                issuer = await self._fetch_issuer(child, url)
            except Exception as exc:  # best effort, and cached so a reclaim doesn't re-ask
                self._failed[url] = self._clock() + self._negative_ttl
                _could_not(host, f"{url}: {type(exc).__name__}: {exc}")
                continue
            logger.info(
                "learned an intermediate certificate",
                extra={
                    "subject": issuer.subject.rfc4514_string(),
                    "issuer": issuer.issuer.rfc4514_string(),
                    "aia_url": url,
                    "host": host,
                },
            )
            return issuer
        return None

    async def _fetch_issuer(self, child: x509.Certificate, url: str) -> x509.Certificate:
        response = await self._client.get(url)
        if response.status_code != 200:
            raise _Unusable(f"HTTP {response.status_code}")
        for candidate in _certificates_in(response.content):
            if candidate.subject == child.issuer:
                return _fit_issuer(child, candidate)
        raise _Unusable(f"nothing served names {child.issuer.rfc4514_string()}")

    async def _handshake_for_leaf(self, host: str, port: int) -> bytes:
        """The origin's leaf, over a verification-free handshake to a vetted address.

        Connects to exactly the addresses :meth:`DestinationGuard.vet` checked, as the
        SOCKS guard does, so there is no rebinding window. Reads the peer certificate
        and closes: no request is sent.
        """
        addresses = await self._guard.vet(host, port)
        unverified = ssl.create_default_context()
        unverified.check_hostname = False
        unverified.verify_mode = ssl.CERT_NONE
        failure: Exception | None = None
        for address in addresses:
            try:
                async with asyncio.timeout(self._timeout):
                    _, writer = await asyncio.open_connection(
                        str(address), port, ssl=unverified, server_hostname=host
                    )
            except (OSError, TimeoutError) as exc:
                failure = exc
                continue
            try:
                der = writer.get_extra_info("ssl_object").getpeercert(binary_form=True)
            finally:
                writer.close()
                with contextlib.suppress(OSError, ssl.SSLError):
                    await writer.wait_closed()
            if der:
                return der
        raise ConnectionError(f"no address of {host}:{port} completed a handshake") from failure


def _could_not(host: str, reason: str) -> None:
    logger.warning(
        "could not complete the certificate chain", extra={"host": host, "reason": reason}
    )


def _ca_issuer_urls(cert: x509.Certificate) -> list[str]:
    try:
        aia = cert.extensions.get_extension_for_class(x509.AuthorityInformationAccess).value
    except x509.ExtensionNotFound:
        return []
    return [
        d.access_location.value
        for d in aia
        if d.access_method == AuthorityInformationAccessOID.CA_ISSUERS
        and isinstance(d.access_location, x509.UniformResourceIdentifier)
        and d.access_location.value.lower().startswith(("http://", "https://"))
    ]


def _certificates_in(body: bytes) -> list[x509.Certificate]:
    """DER, PEM, or a PKCS#7 bag in either encoding: what CAs serve at AIA URLs."""
    loaders: tuple[Callable[[bytes], list[x509.Certificate]], ...] = (
        lambda b: [x509.load_der_x509_certificate(b)],
        x509.load_pem_x509_certificates,
        pkcs7.load_der_pkcs7_certificates,
        pkcs7.load_pem_pkcs7_certificates,
    )
    for load in loaders:
        with contextlib.suppress(ValueError):
            return load(body)
    raise _Unusable("the body is not a certificate in DER, PEM or PKCS#7")


def _fit_issuer(child: x509.Certificate, candidate: x509.Certificate) -> x509.Certificate:
    """``candidate``, if it may be added: it signed ``child``, is a CA, valid, not an anchor."""
    if candidate.issuer == candidate.subject:
        raise _Unusable("self-signed: in the store it would be a trust anchor")
    try:
        ca = candidate.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
    except x509.ExtensionNotFound:
        ca = False
    if not ca:
        raise _Unusable("not a CA certificate")
    now = datetime.datetime.now(datetime.UTC)
    if not candidate.not_valid_before_utc <= now < candidate.not_valid_after_utc:
        raise _Unusable(f"not valid now (until {candidate.not_valid_after_utc.isoformat()})")
    try:
        child.verify_directly_issued_by(candidate)
    except Exception as exc:  # InvalidSignature, ValueError, TypeError: all "did not sign it"
        raise _Unusable(f"did not sign {child.subject.rfc4514_string()}") from exc
    return candidate


def _store_subjects(context: ssl.SSLContext) -> set[x509.Name]:
    """Every subject the context's store holds, anchors and intermediates alike.

    A chain whose next issuer is here needs nothing fetched. ``cryptography`` warns on
    (and may one day refuse) a certifi root with a non-positive serial; such a root is
    skipped, which costs at most one extra walk step.
    """
    subjects = set()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for der in context.get_ca_certs(binary_form=True):
            with contextlib.suppress(ValueError):
                subjects.add(x509.load_der_x509_certificate(der).subject)
    return subjects
