"""The intermediate bundle's refresh: ``scripts/refresh_intermediates.py`` (#298).

The script refuses the whole report on one bad row, because a bundle with a hole
in it is indistinguishable from a complete one once it is loaded: the missing
intermediate shows up months later as one origin's verify failure.
"""

import csv
import datetime
import hashlib
import io

import pytest

from scripts.refresh_intermediates import parse_report, render_bundle
from src.worker.tls import read_bundle_header
from tests.worker._certs import NOW, issue

COLUMNS = [
    "Subject",
    "Issuer",
    "SHA256",
    "Full CRL Issued By This CA",
    "PEM",
    "JSON Array of Partitioned CRLs",
]


def report(*rows: dict[str, str]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=COLUMNS, quoting=csv.QUOTE_ALL)
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return out.getvalue()


def row(cert, *, sha256: str | None = None) -> dict[str, str]:
    return {
        "Subject": cert.cert.subject.rfc4514_string(),
        "Issuer": cert.cert.issuer.rfc4514_string(),
        "SHA256": sha256 or cert.sha256,
        "Full CRL Issued By This CA": "",
        "PEM": cert.pem,
        "JSON Array of Partitioned CRLs": "",
    }


@pytest.fixture(scope="module")
def chain():
    root = issue("Test Root")
    return (
        root,
        issue("Test Intermediate A", issuer=root),
        issue("Test Intermediate B", issuer=root),
    )


def test_a_good_report_parses_every_row(chain):
    _, a, b = chain
    parsed = parse_report(report(row(a), row(b)), now=NOW)
    assert {c.subject for c in parsed.certs} == {a.cert.subject, b.cert.subject}
    assert parsed.dropped == []


def test_a_self_signed_row_is_dropped_and_named(chain):
    """Loaded into a verify store, a self-signed certificate is a trust *anchor*.

    Mozilla's intermediate report held four on 2026-12-08, none of them in certifi:
    loaded as-is they would have widened the anchors by four roots (#298).
    """
    root, a, _ = chain
    parsed = parse_report(report(row(a), row(root)), now=NOW)
    assert [c.subject for c in parsed.certs] == [a.cert.subject]
    assert parsed.dropped == [root.cert.subject.rfc4514_string()]


@pytest.mark.parametrize("fault", ["sha", "not-ca", "expired", "garbage"])
def test_one_bad_row_refuses_the_whole_report(chain, fault):
    root, a, _ = chain
    if fault == "sha":
        bad = row(a, sha256="00" * 32)
    elif fault == "not-ca":
        bad = row(issue("Test Leaf", issuer=root, ca=False))
    elif fault == "expired":
        bad = row(
            issue(
                "Test Expired",
                issuer=root,
                not_before=NOW - datetime.timedelta(days=30),
                not_after=NOW - datetime.timedelta(days=1),
            )
        )
    else:
        bad = {**row(a), "PEM": "-----BEGIN CERTIFICATE-----\nnope\n-----END CERTIFICATE-----"}

    with pytest.raises(ValueError, match="row 2"):
        parse_report(report(row(a), bad), now=NOW)


def test_an_empty_report_is_refused():
    with pytest.raises(ValueError, match="no certificates"):
        parse_report(report(), now=NOW)


def test_a_report_missing_a_column_is_refused(chain):
    _, a, _ = chain
    text = report(row(a)).replace('"SHA256"', '"Fingerprint"', 1)
    with pytest.raises(ValueError, match="SHA256"):
        parse_report(text, now=NOW)


def test_the_bundle_is_sorted_and_carries_its_provenance(chain, tmp_path):
    _, a, b = chain
    text = report(row(a), row(b))
    certs = parse_report(text, now=NOW).certs
    retrieved = datetime.datetime(2026, 12, 8, 16, 20, tzinfo=datetime.UTC)

    bundle = render_bundle(
        certs, source="https://example.test/report", retrieved=retrieved, report=text
    )
    again = render_bundle(
        list(reversed(certs)),
        source="https://example.test/report",
        retrieved=retrieved,
        report=text,
    )

    assert bundle == again
    first, second = sorted([a.sha256, b.sha256])
    assert bundle.index(a.pem if a.sha256 == first else b.pem) < bundle.index(
        b.pem if b.sha256 == second else a.pem
    )
    path = tmp_path / "bundle.pem"
    path.write_text(bundle)
    header = read_bundle_header(path)
    assert header.source == "https://example.test/report"
    assert header.retrieved == retrieved
    assert header.count == 2
    assert header.report_sha256 == hashlib.sha256(text.encode()).hexdigest()
