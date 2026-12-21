"""TLS errors through the worker's own client: after the handshake (#173), and a
certificate that fails verification during it (#296).

httpcore maps a handshake's ``ssl.SSLError`` to ``ConnectError``, and not one a
later read or write raises: anyio converts only the EOF and syscall cases, so a
record that fails its MAC mid-response reaches ``_fetch`` as the raw
``ssl.SSLError`` — not an ``httpx.HTTPError``, and not the builtin
``ConnectionError`` the loop retries. Left there it lands in the loop's
unclassified branch, the one ``UnicodeEncodeError`` would have reached before
``HEADER_VALUE``: retried to the delivery ceiling, then closed ``handler_error``.

Measured on a real socket for #173, with a forged record before the status line
and after part of the body. A mock here, because a forged record needs a TLS
origin and the guard refuses loopback; the mock raises from the same two places.

Through ``build_fetch_client``'s stack rather than a fake fetcher, so the test
also shows neither the guard nor the ceiling's stream wrapper turns the error into
something else on the way.
"""

import ssl

import httpcore
import httpx
import pytest
from co_core.pure.adapters.bus.streams import dlq_name
from co_core_aio.fetch import AsyncFetchDriver

from src.core.config import get_settings
from src.core.errors import (
    CompletedWithoutBlobError,
    FailureReason,
    PermanentError,
    TransientFetchError,
)
from src.worker.fetch_wiring import build_fetch_client
from src.worker.handler import CertificateVerifyError
from src.worker.loop import _TRANSIENT_ERRORS, Outcome, poll_once
from tests.worker.conftest import (
    GROUP,
    TOPIC,
    collected_reports,
    command,
    make_command,
    process_one,
    published_facts,
)

# A public literal, so the guard checks the address without a resolve.
PUBLIC_URL = "https://93.184.216.34/page"


def bad_record() -> ssl.SSLError:
    """The error a forged record raised on the real socket, as OpenSSL names it."""
    return ssl.SSLError(1, "[SSL: DECRYPTION_FAILED_OR_BAD_RECORD_MAC] decryption failed")


class BadRecordBody(httpx.AsyncByteStream):
    """A body whose second record fails its MAC, after the first arrived intact."""

    async def __aiter__(self):
        yield b"<html>"
        raise bad_record()


def answer_before_the_status_line(request: httpx.Request) -> httpx.Response:
    raise bad_record()


def answer_mid_body(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, headers={"content-type": "text/html"}, stream=BadRecordBody())


@pytest.mark.parametrize(
    "answer",
    [answer_before_the_status_line, answer_mid_body],
    ids=["before-the-status-line", "mid-body"],
)
async def test_a_tls_error_after_the_handshake_is_transient(
    handler, fake_redis, monkeypatch, answer
):
    """A peer's broken record is the network's fault for now, not the command's forever."""
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(TransientFetchError, match="BAD_RECORD_MAC") as caught:
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))

    assert isinstance(caught.value.__cause__, ssl.SSLError)
    assert await published_facts(fake_redis) == []


# --------------------------------------------------------------------------- #296
#
# A certificate that fails verification is the origin's configuration, sent the same
# way on every retry, so it is left to the delivery ceiling instead of retried
# forever: the browser path's rule (#138 CR 15), now the HTTP path's too.
#
# The chain is built the way the scratch measurement for #296 found it through this
# client (httpx 0.29.0, httpcore 1.0.9): ``httpx.ConnectError`` →cause
# ``httpcore.ConnectError`` →*context* ``ssl.SSLCertVerificationError``. httpcore's
# pool re-raises ``from None``, so the ssl error survives as ``__context__`` alone.
# No live TLS origin: the guard refuses loopback, and nothing here reaches the internet.

# (verify_code, verify_message) as measured: leg.wa.gov and incomplete-chain.badssl.com,
# then expired, self-signed, untrusted-root and wrong.host.
MEASURED_VERIFY_FAILURES = [
    (20, "unable to get local issuer certificate"),
    (10, "certificate has expired"),
    (18, "self-signed certificate"),
    (19, "self-signed certificate in certificate chain"),
    (62, "Hostname mismatch, certificate is not valid for '93.184.216.34'."),
]


def verify_failure(code: int, message: str) -> ssl.SSLCertVerificationError:
    """The error OpenSSL raised for each measured origin."""
    exc = ssl.SSLCertVerificationError(
        1, f"[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: {message} (_ssl.c:1000)"
    )
    exc.verify_code = code
    exc.verify_message = message
    return exc


def as_httpx_raises_it(error: ssl.SSLError) -> httpx.ConnectError:
    """``error`` wrapped as the handshake wraps it: httpcore's, re-raised ``from None``."""
    try:
        try:
            raise error
        except ssl.SSLError as exc:
            raise httpcore.ConnectError(str(exc)) from None
    except httpcore.ConnectError as exc:
        wrapped = httpx.ConnectError(str(exc))
        wrapped.__cause__ = exc
        return wrapped


def raising(error: BaseException):
    def answer(request: httpx.Request) -> httpx.Response:
        raise error

    return answer


def test_the_measured_chain_keeps_the_ssl_error_as_context_only():
    """The shape the classifier has to read; walking ``__cause__`` alone finds nothing."""
    error = as_httpx_raises_it(verify_failure(20, "unable to get local issuer certificate"))

    inner = error.__cause__
    assert isinstance(inner, httpcore.ConnectError)
    assert inner.__cause__ is None
    assert inner.__suppress_context__
    assert isinstance(inner.__context__, ssl.SSLCertVerificationError)


@pytest.mark.parametrize(("code", "message"), MEASURED_VERIFY_FAILURES, ids=lambda v: str(v))
async def test_a_certificate_verify_failure_is_left_to_the_ceiling(
    handler, fake_redis, monkeypatch, code, message
):
    """Not transient: the origin sends the same chain on every retry."""
    error = as_httpx_raises_it(verify_failure(code, message))
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError, match=f"verify_code {code}") as caught:
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))

    assert PUBLIC_URL in str(caught.value)
    assert message in str(caught.value)
    assert caught.value.__cause__ is error
    assert await published_facts(fake_redis) == []


async def test_a_raw_certificate_verify_failure_is_left_to_the_ceiling(
    handler, fake_redis, monkeypatch
):
    """Through #173's ``ssl.SSLError`` arm too, should one ever arrive unwrapped."""
    error = verify_failure(20, "unable to get local issuer certificate")
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError, match="verify_code 20"):
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))


async def test_a_handshake_failure_that_is_not_verification_stays_transient(
    handler, fake_redis, monkeypatch
):
    """The boundary is the type: a plain ``ssl.SSLError`` includes EOFs and resets."""
    error = as_httpx_raises_it(
        ssl.SSLError(1, "[SSL: SSLV3_ALERT_HANDSHAKE_FAILURE] sslv3 alert handshake failure")
    )
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(TransientFetchError, match="HANDSHAKE_FAILURE"):
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))


def test_a_certificate_verify_failure_reaches_the_unclassified_arm():
    """None of the loop's three named fates may catch it, or the ceiling never applies."""
    assert not issubclass(CertificateVerifyError, _TRANSIENT_ERRORS)
    assert not issubclass(CertificateVerifyError, (PermanentError, CompletedWithoutBlobError))


async def _process_a_verify_failure(handler, fake_redis, consumer, settings, monkeypatch, reports):
    error = as_httpx_raises_it(verify_failure(20, "unable to get local issuer certificate"))
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )
    await fake_redis.xadd(TOPIC, make_command(command_id="cmd-bad-chain", url=PUBLIC_URL))
    message = (await poll_once(fake_redis, consumer, settings, group=GROUP))[0]
    async with build_fetch_client(get_settings()) as client:
        return await process_one(
            fake_redis,
            consumer,
            settings,
            message,
            handler(AsyncFetchDriver(client)),
            reporter=reports,
        )


async def test_below_the_ceiling_a_verify_failure_retries_silently(
    handler, fake_redis, consumer, settings, monkeypatch, caplog
):
    """An origin fixed within the ceiling's window still succeeds.

    The journal line is the assertion that tells this apart from the transient arm
    (CR 2): both return ``RETRY`` with nothing reported, and only one ever stops.
    """
    reports = collected_reports()

    with caplog.at_level("WARNING", logger="src.worker.loop"):
        outcome = await _process_a_verify_failure(
            handler, fake_redis, consumer, settings, monkeypatch, reports
        )

    assert outcome is Outcome.RETRY
    assert reports.reports == []
    assert await fake_redis.xlen(dlq_name(TOPIC)) == 0
    messages = [record.message for record in caplog.records]
    assert "unclassified failure — leaving the message pending for redelivery" in messages
    assert not any(message.startswith("transient failure") for message in messages)


async def test_at_the_ceiling_a_verify_failure_closes_as_handler_error(
    handler, fake_redis, consumer, settings, monkeypatch
):
    """Fact, then DLQ: the issuer hears it within the ceiling, not when the origin is fixed."""
    monkeypatch.setattr(settings, "max_delivery_attempts", 1)
    reports = collected_reports()

    outcome = await _process_a_verify_failure(
        handler, fake_redis, consumer, settings, monkeypatch, reports
    )

    assert outcome is Outcome.DEAD_LETTERED
    assert await fake_redis.xlen(dlq_name(TOPIC)) == 1
    (report,) = reports.reports
    assert report.reason is FailureReason.HANDLER_ERROR
    assert report.attempts == 1
    assert "CertificateVerifyError" in report.detail
    assert "verify_code 20" in report.detail


async def test_a_redirect_hops_verify_failure_names_the_hop(handler, fake_redis, monkeypatch):
    """CR 1: ``detail`` is the only place the cause lives, so it names the host that failed.

    ``AsyncClient`` attaches each hop's request to its ``RequestError``, which is how
    the hop is known; the submitted URL's origin is fine here.
    """
    hop = "https://93.184.216.35/elsewhere"
    error = as_httpx_raises_it(verify_failure(20, "unable to get local issuer certificate"))

    def answer(request: httpx.Request) -> httpx.Response:
        if str(request.url) == PUBLIC_URL:
            return httpx.Response(302, headers={"location": hop})
        raise error

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError) as caught:
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))

    assert f"redirected to {hop}" in str(caught.value)
    assert str(caught.value).startswith(PUBLIC_URL)


async def test_a_verify_failure_without_its_attributes_keeps_its_message(
    handler, fake_redis, monkeypatch
):
    """CR 3: only ``_ssl`` sets ``verify_code``/``verify_message``; a hand-built one lacks both."""
    bare = ssl.SSLCertVerificationError(1, "[SSL: CERTIFICATE_VERIFY_FAILED] built elsewhere")
    error = as_httpx_raises_it(bare)
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError, match="built elsewhere"):
            await handler(AsyncFetchDriver(client))(command(url=PUBLIC_URL))


# --------------------------------------------------------------------------- #298
#
# An incomplete chain (codes 20 and 2) is handed to the AIA completer once; if it
# learned anything the fetch is retried once, inside the same deadline. Every other
# verify failure is #296's, untouched.


class FakeCompleter:
    """``ChainCompleter``'s seam: learns ``learns`` certificates per call, and records it."""

    def __init__(self, learns: int) -> None:
        self.learns = learns
        self.calls: list[tuple[str, int]] = []

    async def complete(self, host: str, port: int) -> int:
        self.calls.append((host, port))
        return self.learns


def failing_until_completed(completer: FakeCompleter, code: int, message: str):
    """The origin fails verification until the completer has learned something."""
    requests: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(str(request.url))
        if completer.calls and completer.learns:
            return httpx.Response(200, headers={"content-type": "text/html"}, content=b"<p>ok</p>")
        raise as_httpx_raises_it(verify_failure(code, message))

    return answer, requests


@pytest.mark.parametrize(
    ("code", "message"),
    [(20, "unable to get local issuer certificate"), (2, "unable to get issuer certificate")],
)
async def test_an_incomplete_chain_is_completed_and_the_fetch_retried_once(
    handler, fake_redis, monkeypatch, code, message
):
    completer = FakeCompleter(learns=1)
    answer, requests = failing_until_completed(completer, code, message)
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))

    async with build_fetch_client(get_settings()) as client:
        await handler(AsyncFetchDriver(client), completer=completer)(command(url=PUBLIC_URL))

    assert completer.calls == [("93.184.216.34", 443)]
    assert requests == [PUBLIC_URL, PUBLIC_URL]
    (fact,) = await published_facts(fake_redis)
    assert fact.url == PUBLIC_URL


async def test_a_chain_the_completer_cannot_complete_stays_296s(handler, fake_redis, monkeypatch):
    completer = FakeCompleter(learns=0)
    answer, requests = failing_until_completed(
        completer, 20, "unable to get local issuer certificate"
    )
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError, match="verify_code 20"):
            await handler(AsyncFetchDriver(client), completer=completer)(command(url=PUBLIC_URL))

    assert completer.calls == [("93.184.216.34", 443)]
    assert requests == [PUBLIC_URL]


@pytest.mark.parametrize(("code", "message"), MEASURED_VERIFY_FAILURES[1:], ids=lambda v: str(v))
async def test_a_failure_no_intermediate_fixes_is_never_chased(
    handler, fake_redis, monkeypatch, code, message
):
    completer = FakeCompleter(learns=1)
    error = as_httpx_raises_it(verify_failure(code, message))
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError, match=f"verify_code {code}"):
            await handler(AsyncFetchDriver(client), completer=completer)(command(url=PUBLIC_URL))

    assert completer.calls == []


async def test_a_retry_that_still_fails_is_not_chased_again(handler, fake_redis, monkeypatch):
    """One chase and one retry per handle: the completer learned the wrong thing."""
    completer = FakeCompleter(learns=1)
    error = as_httpx_raises_it(verify_failure(20, "unable to get local issuer certificate"))
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(raising(error))
    )

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError):
            await handler(AsyncFetchDriver(client), completer=completer)(command(url=PUBLIC_URL))

    assert completer.calls == [("93.184.216.34", 443)]


async def test_the_chase_is_for_the_hop_that_failed(handler, fake_redis, monkeypatch):
    completer = FakeCompleter(learns=0)
    hop = "https://93.184.216.35:8443/elsewhere"
    error = as_httpx_raises_it(verify_failure(20, "unable to get local issuer certificate"))

    def answer(request: httpx.Request) -> httpx.Response:
        if str(request.url) == PUBLIC_URL:
            return httpx.Response(302, headers={"location": hop})
        raise error

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(answer))

    async with build_fetch_client(get_settings()) as client:
        with pytest.raises(CertificateVerifyError):
            await handler(AsyncFetchDriver(client), completer=completer)(command(url=PUBLIC_URL))

    assert completer.calls == [("93.184.216.35", 8443)]


def test_an_error_no_client_attached_a_request_to_names_no_hop():
    """``RequestError.request`` raises until a client attaches one: no hop, not a crash."""
    from src.worker.handler import _hop

    assert _hop(httpx.ConnectError("raised by a transport alone")) is None
