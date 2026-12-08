"""The fetch client's trust store (#298): certifi's roots plus Mozilla's intermediates.

The intermediates only help *build* a chain; the anchors stay certifi's. That's the
property everything else here rests on, so it is measured in-process against a
generated hierarchy as well as stated.
"""

import ssl

import certifi
import pytest
from cryptography import x509

from src.worker.tls import BUNDLE_PATH, build_verify_context, read_bundle_header
from tests.worker._certs import issue


def test_the_vendored_bundle_matches_its_header():
    header = read_bundle_header(BUNDLE_PATH)
    certs = x509.load_pem_x509_certificates(BUNDLE_PATH.read_bytes())

    assert header.count == len(certs) > 1000
    assert header.source.startswith("https://ccadb.")
    for cert in certs:
        assert cert.extensions.get_extension_for_class(x509.BasicConstraints).value.ca


def test_the_bundle_holds_leg_wa_govs_missing_intermediate():
    """The #296 origin: `*.leg.wa.gov` served without this one, from 2026-12-08."""
    subjects = {
        c.subject.rfc4514_string()
        for c in x509.load_pem_x509_certificates(BUNDLE_PATH.read_bytes())
    }
    assert "CN=GlobalSign GCC R46 OV TLS CA 2025,O=GlobalSign nv-sa,C=BE" in subjects


def test_the_bundle_holds_no_self_signed_certificate():
    """One would be a trust anchor certifi never granted (see ``test_a_self_signed_…``)."""
    certs = x509.load_pem_x509_certificates(BUNDLE_PATH.read_bytes())
    assert [c.subject.rfc4514_string() for c in certs if c.issuer == c.subject] == []


def test_the_context_holds_certifis_roots_and_the_bundle():
    context = build_verify_context()
    roots = ssl.create_default_context(cafile=certifi.where()).cert_store_stats()["x509_ca"]

    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
    assert (
        context.cert_store_stats()["x509_ca"] >= roots + read_bundle_header(BUNDLE_PATH).count - 5
    )
    assert not context.verify_flags & ssl.VERIFY_X509_PARTIAL_CHAIN


def test_a_bundle_with_a_malformed_header_stops_the_build(tmp_path):
    path = tmp_path / "bundle.pem"
    path.write_text("# source: https://ccadb.example.test/report\n# certificates: many\n")
    with pytest.raises(ValueError, match="header is incomplete or malformed"):
        build_verify_context(path)


def test_a_missing_bundle_stops_the_build(tmp_path):
    with pytest.raises(FileNotFoundError):
        build_verify_context(tmp_path / "absent.pem")


def test_a_bundle_whose_count_disagrees_with_its_header_stops_the_build(tmp_path):
    root = issue("Test Root")
    a = issue("Test Intermediate", issuer=root)
    path = tmp_path / "bundle.pem"
    path.write_text(
        "# source: https://ccadb.example.test/report\n"
        "# retrieved: 2026-12-08T16:20:00Z\n"
        "# certificates: 2\n"
        "# report-sha256: " + "0" * 64 + "\n" + a.pem
    )
    with pytest.raises(ValueError, match="declares 2 certificates, the file holds 1"):
        build_verify_context(path)


def test_a_bundle_holding_a_self_signed_certificate_stops_the_build(tmp_path):
    """Defence in depth behind the refresh script's filter: it would be an anchor."""
    root = issue("Test Root")
    path = tmp_path / "bundle.pem"
    path.write_text(
        "# source: https://ccadb.example.test/report\n"
        "# retrieved: 2026-12-08T16:20:00Z\n"
        "# certificates: 1\n"
        "# report-sha256: " + "0" * 64 + "\n" + root.pem
    )
    with pytest.raises(ValueError, match="self-signed"):
        build_verify_context(path)


def test_a_self_signed_certificate_in_the_store_is_an_anchor(tmp_path):
    """Why the two refusals above exist: OpenSSL trusts it outright."""
    rogue = issue("Rogue Root")
    leaf = issue("leaf.test", issuer=rogue, ca=False, san_dns="leaf.test")
    handshake(ssl.create_default_context(cadata=rogue.pem), leaf, tmp_path)


def test_an_intermediate_alone_is_not_an_anchor(tmp_path):
    """Measured for #298 against leg.wa.gov (code 2); here in-process, over memory BIOs.

    A store holding only the intermediate can't verify a leaf it signed: without
    ``VERIFY_X509_PARTIAL_CHAIN`` OpenSSL's chain must end at a self-signed root.
    """
    root = issue("Test Root")
    intermediate = issue("Test Intermediate", issuer=root)
    leaf = issue("leaf.test", issuer=intermediate, ca=False, san_dns="leaf.test")

    alone = ssl.create_default_context(cadata=intermediate.pem)
    with pytest.raises(ssl.SSLCertVerificationError) as caught:
        handshake(alone, leaf, tmp_path)
    assert caught.value.verify_code == 2

    anchored = ssl.create_default_context(cadata=root.pem + intermediate.pem)
    handshake(anchored, leaf, tmp_path)


def handshake(client: ssl.SSLContext, leaf, tmp_path, *, chain=()) -> None:
    """A full TLS handshake between ``client`` and a server presenting ``leaf`` (+ ``chain``).

    Memory BIOs, so OpenSSL verifies for real with no socket and nothing on the wire.
    """
    cert = tmp_path / "server.pem"
    cert.write_text(leaf.pem + "".join(c.pem for c in chain))
    key = tmp_path / "server.key"
    key.write_text(leaf.key_pem)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)

    c_in, c_out, s_in, s_out = (ssl.MemoryBIO() for _ in range(4))
    client_side = client.wrap_bio(c_in, c_out, server_hostname="leaf.test")
    server_side = server.wrap_bio(s_in, s_out, server_side=True)
    done = {"client": False, "server": False}
    for _ in range(20):
        for name, side, out, peer_in in (
            ("client", client_side, c_out, s_in),
            ("server", server_side, s_out, c_in),
        ):
            if not done[name]:
                try:
                    side.do_handshake()
                    done[name] = True
                except ssl.SSLWantReadError:
                    pass
            data = out.read()
            if data:
                peer_in.write(data)
        if all(done.values()):
            return
    raise AssertionError("the handshake never finished")
