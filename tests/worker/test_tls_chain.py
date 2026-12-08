"""The AIA chain completer (#298): learn a missing intermediate from the leaf's URL.

Unit tests run the completer's own guarded issuer client with the wire mocked
(``httpx.AsyncHTTPTransport`` → ``MockTransport``) and the leaf handed in, against a
generated hierarchy. The last test is end to end on loopback sockets: a TLS origin
that leaves its intermediate out, an HTTP "CA" serving it, real OpenSSL both sides.
Nothing reaches the internet.
"""

import asyncio
import datetime
import logging
import ssl

import httpx
import pytest

from src.worker.tls import ChainCompleter
from tests.worker._certs import issue, pkcs7_bag

# Public literals, so the guard checks addresses without a resolve.
CA_URL = "http://93.184.216.34/issuer.der"
CA_URL_2 = "http://93.184.216.35/upper.der"
DEFAULT_BLOCKED = None  # the production deny set


@pytest.fixture
def hierarchy():
    root = issue("Test Root")
    upper = issue("Test Upper", issuer=root)
    lower = issue("Test Lower", issuer=upper, aia=CA_URL_2)
    leaf = issue("leaf.test", issuer=lower, ca=False, aia=CA_URL, san_dns="leaf.test")
    return root, upper, lower, leaf


def anchored(*certs) -> ssl.SSLContext:
    return ssl.create_default_context(cadata="".join(c.pem for c in certs))


def serving(monkeypatch, pages: dict[str, bytes | int]) -> list[str]:
    """Mock the wire under the completer's real client; returns the URLs requested."""
    asked: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        asked.append(str(request.url))
        page = pages.get(str(request.url), 404)
        if isinstance(page, int):
            return httpx.Response(page)
        return httpx.Response(200, content=page)

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))
    return asked


def completer(context, leaf, **kwargs) -> ChainCompleter:
    async def read_leaf(host: str, port: int) -> bytes:
        return leaf.der

    return ChainCompleter(
        context, blocked=kwargs.pop("blocked", None), read_leaf=read_leaf, **kwargs
    )


def store_size(context: ssl.SSLContext) -> int:
    return context.cert_store_stats()["x509_ca"]


async def test_one_missing_intermediate_is_learned(monkeypatch, hierarchy):
    root, upper, lower, leaf = hierarchy
    context = anchored(root, upper)
    asked = serving(monkeypatch, {CA_URL: lower.der})
    before = store_size(context)

    async with completer(context, leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 1

    assert asked == [CA_URL]
    assert store_size(context) == before + 1


async def test_two_missing_levels_are_learned_and_the_walk_stops_at_a_known_issuer(
    monkeypatch, hierarchy
):
    """incomplete-chain.badssl.com's shape: YR2, then Root YR (cross-signed by a root)."""
    root, upper, lower, leaf = hierarchy
    context = anchored(root)
    asked = serving(monkeypatch, {CA_URL: lower.der, CA_URL_2: upper.der})

    async with completer(context, leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 2

    assert asked == [CA_URL, CA_URL_2]


async def test_a_chain_the_store_can_already_build_fetches_nothing(monkeypatch, hierarchy):
    root, upper, lower, leaf = hierarchy
    asked = serving(monkeypatch, {})

    async with completer(anchored(root, upper, lower), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 0

    assert asked == []


@pytest.mark.parametrize("encoding", ["pem", "pkcs7"])
async def test_pem_and_pkcs7_bodies_are_read(monkeypatch, hierarchy, encoding):
    root, upper, lower, leaf = hierarchy
    body = lower.pem.encode() if encoding == "pem" else pkcs7_bag(lower)
    serving(monkeypatch, {CA_URL: body})

    async with completer(anchored(root, upper), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 1


def _refusals():
    root = issue("Test Root")
    lower = issue("Test Lower", issuer=root)
    other_key = issue("Test Lower", issuer=root)  # same name, another key: did not sign the leaf
    # Re-issues of the real signer, with its key, so each one fails exactly one rule:
    # the leaf's signature verifies against all of them.
    not_ca = issue("Test Lower", issuer=root, ca=False, key=lower.key)
    import datetime

    from tests.worker._certs import NOW

    expired = issue(
        "Test Lower",
        issuer=root,
        not_before=NOW - datetime.timedelta(days=30),
        not_after=NOW - datetime.timedelta(days=1),
        key=lower.key,
    )
    # A self-signed "intermediate" that really did sign the leaf: what a hostile origin
    # would serve to plant an anchor. In the store it would be trusted outright.
    rogue = issue("Test Lower")
    return {
        "wrong-signer": (root, lower, other_key.der),
        "not-a-ca": (root, lower, not_ca.der),
        "expired": (root, lower, expired.der),
        "self-signed": (root, rogue, rogue.der),
        "a-different-subject": (root, lower, root.der),
        "garbage": (root, lower, b"not a certificate"),
        "no-basic-constraints": (
            root,
            lower,
            issue("Test Lower", issuer=root, key=lower.key, basic_constraints=False).der,
        ),
    }


@pytest.mark.parametrize("case", list(_refusals()))
async def test_a_certificate_that_does_not_fit_is_never_learned(monkeypatch, case, caplog):
    root, signer, served = _refusals()[case]
    leaf = issue("leaf.test", issuer=signer, ca=False, aia=CA_URL)
    context = anchored(root)
    serving(monkeypatch, {CA_URL: served})
    before = store_size(context)

    with caplog.at_level(logging.WARNING, logger="src.worker.tls"):
        async with completer(context, leaf) as chain:
            assert await chain.complete("leaf.test", 443) == 0

    assert store_size(context) == before
    assert any(r.message == "could not complete the certificate chain" for r in caplog.records)


async def test_a_body_over_the_cap_is_refused(monkeypatch, hierarchy):
    root, upper, lower, leaf = hierarchy
    serving(monkeypatch, {CA_URL: lower.der + b"\0" * (64 * 1024)})

    async with completer(anchored(root, upper), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 0


async def test_a_private_aia_url_is_refused_before_the_request(monkeypatch):
    """The issuer GET goes through the same destination guard as a fetch hop (#95)."""
    root = issue("Test Root")
    lower = issue("Test Lower", issuer=root)
    leaf = issue("leaf.test", issuer=lower, ca=False, aia="http://10.0.0.1/issuer.der")
    asked = serving(monkeypatch, {"http://10.0.0.1/issuer.der": lower.der})

    async with completer(anchored(root), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 0

    assert asked == []


async def test_only_http_and_https_aia_urls_are_followed(monkeypatch):
    root = issue("Test Root")
    lower = issue("Test Lower", issuer=root)
    leaf = issue("leaf.test", issuer=lower, ca=False, aia="ldap://93.184.216.34/cn=x")
    asked = serving(monkeypatch, {})

    async with completer(anchored(root), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 0

    assert asked == []


async def test_a_failing_aia_url_is_not_asked_again_within_the_hour(monkeypatch, hierarchy):
    root, upper, lower, leaf = hierarchy
    asked = serving(monkeypatch, {CA_URL: 503})
    now = [1000.0]

    async with completer(anchored(root, upper), leaf, clock=lambda: now[0]) as chain:
        await chain.complete("leaf.test", 443)
        await chain.complete("leaf.test", 443)
        assert asked == [CA_URL]
        now[0] += 3601
        await chain.complete("leaf.test", 443)

    assert asked == [CA_URL, CA_URL]


async def test_learning_stops_at_the_cap(monkeypatch, hierarchy, caplog):
    root, upper, lower, leaf = hierarchy
    serving(monkeypatch, {CA_URL: lower.der, CA_URL_2: upper.der})

    with caplog.at_level(logging.WARNING, logger="src.worker.tls"):
        async with completer(anchored(root), leaf, max_learned=1) as chain:
            assert await chain.complete("leaf.test", 443) == 1

    assert any("cap" in str(getattr(r, "reason", "")) for r in caplog.records)


async def test_an_unreadable_leaf_completes_nothing(monkeypatch):
    async def read_leaf(host: str, port: int) -> bytes:
        raise ConnectionRefusedError("nobody home")

    async with ChainCompleter(
        anchored(issue("Test Root")), blocked=None, read_leaf=read_leaf
    ) as chain:
        assert await chain.complete("leaf.test", 443) == 0


def _leaf_with_an_empty_san() -> bytes:
    """A leaf that loads but whose extensions don't parse.

    cryptography reads extensions lazily, and since 51 it rejects an empty
    ``GeneralNames`` (RFC 5280 4.2.1.6), so the leaf loads and ``.extensions`` raises.
    """
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtensionOID, NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "leaf.test")])
    now = datetime.datetime.now(datetime.UTC)
    empty_san = x509.UnrecognizedExtension(ExtensionOID.SUBJECT_ALTERNATIVE_NAME, b"\x30\x00")
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Unknown CA")]))
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(empty_san, critical=False)
        .sign(key, hashes.SHA256())
    )
    return cert.public_bytes(serialization.Encoding.DER)


async def test_a_leaf_whose_extensions_dont_parse_completes_nothing(monkeypatch, caplog):
    """Best effort, like an unreadable leaf: the verify failure stands (#311).

    Escaping as a ``ValueError`` would land in the loop's unclassified arm and burn the
    command's delivery budget instead of failing it as a verify failure at once.
    """
    der = _leaf_with_an_empty_san()

    async def read_leaf(host: str, port: int) -> bytes:
        return der

    asked = serving(monkeypatch, {})
    with caplog.at_level(logging.WARNING):
        async with ChainCompleter(
            anchored(issue("Test Root")), blocked=None, read_leaf=read_leaf
        ) as chain:
            assert await chain.complete("leaf.test", 443) == 0

    assert asked == []
    assert any("ValueError" in str(getattr(r, "reason", "")) for r in caplog.records)


async def test_the_leaf_reader_refuses_a_private_origin():
    """The verification-free handshake goes only where the guard says a fetch may.

    A listener on loopback counts connections, so this can't pass merely because
    nothing answered.
    """
    connections = []

    async def count(reader, writer):
        connections.append(True)
        writer.close()

    listener = await asyncio.start_server(count, "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    try:
        async with ChainCompleter(anchored(issue("Test Root")), blocked=None) as chain:
            assert await chain.complete("127.0.0.1", port) == 0
    finally:
        listener.close()
        await listener.wait_closed()

    assert connections == []


async def test_a_leaf_naming_no_aia_url_completes_nothing(monkeypatch):
    root = issue("Test Root")
    lower = issue("Test Lower", issuer=root)
    leaf = issue("leaf.test", issuer=lower, ca=False)
    asked = serving(monkeypatch, {})

    async with completer(anchored(root), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 0

    assert asked == []


async def test_the_walk_stops_at_its_depth(monkeypatch):
    """Three levels at most: a fourth missing one is left to #296's ceiling."""
    root = issue("Test Root")
    urls = [f"http://93.184.216.{n}/i.der" for n in (40, 41, 42, 43)]
    level4 = issue("Level 4", issuer=root, aia=None)
    level3 = issue("Level 3", issuer=level4, aia=urls[3])
    level2 = issue("Level 2", issuer=level3, aia=urls[2])
    level1 = issue("Level 1", issuer=level2, aia=urls[1])
    leaf = issue("leaf.test", issuer=level1, ca=False, aia=urls[0])
    asked = serving(
        monkeypatch,
        {urls[0]: level1.der, urls[1]: level2.der, urls[2]: level3.der, urls[3]: level4.der},
    )

    async with completer(anchored(root), leaf) as chain:
        assert await chain.complete("leaf.test", 443) == 3

    assert asked == urls[:3]


async def test_an_origin_that_refuses_the_connection_completes_nothing():
    """The default leaf reader, against a port that has just closed."""
    listener = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    listener.close()
    await listener.wait_closed()

    async with ChainCompleter(anchored(issue("Test Root")), blocked=()) as chain:
        assert await chain.complete("127.0.0.1", port) == 0


# --------------------------------------------------------------------------- end to end


async def test_end_to_end_a_real_origin_missing_its_intermediate(tmp_path):
    """Loopback only, guard narrowed to nothing for this test; real OpenSSL both sides.

    The origin serves its leaf alone. The first GET fails verify_code 20; the completer
    reads the leaf over a verification-free handshake, fetches the intermediate from
    the leaf's AIA URL, adds it to the shared context; the same client's retry is 200.
    """
    root = issue("Test Root")
    lower = issue("Test Lower", issuer=root)

    ca = await asyncio.start_server(_http_serving(lower.der), "127.0.0.1", 0)
    ca_port = ca.sockets[0].getsockname()[1]
    leaf = issue(
        "127.0.0.1",
        issuer=lower,
        ca=False,
        aia=f"http://127.0.0.1:{ca_port}/issuer.der",
        san_ip="127.0.0.1",
    )
    (tmp_path / "leaf.pem").write_text(leaf.pem)
    (tmp_path / "leaf.key").write_text(leaf.key_pem)
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(tmp_path / "leaf.pem", tmp_path / "leaf.key")
    origin = await asyncio.start_server(
        _http_serving(b"<html>hello</html>"), "127.0.0.1", 0, ssl=server_context
    )
    port = origin.sockets[0].getsockname()[1]
    url = f"https://127.0.0.1:{port}/"

    context = anchored(root)
    try:
        async with httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(verify=context)) as client:
            with pytest.raises(httpx.ConnectError, match="unable to get local issuer"):
                await client.get(url)

            async with ChainCompleter(context, blocked=()) as chain:
                assert await chain.complete("127.0.0.1", port) == 1

            response = await client.get(url)
            assert response.status_code == 200
            assert response.text == "<html>hello</html>"
    finally:
        for server in (origin, ca):
            server.close()
            await server.wait_closed()


def _http_serving(body: bytes):
    async def serve(reader, writer):
        try:
            await reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, ConnectionError, ssl.SSLError):
            writer.close()
            return
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % len(body) + body
        )
        await writer.drain()
        writer.close()

    return serve
