"""Helpers for driving the consumer loop, against the fake broker and the real one.

Messages are built through co-core's own ``to_wire`` rather than a hand-written
field map, so a producer-side envelope change breaks these tests instead of
silently drifting from what the archiver actually publishes.

``scratch_topic`` is the live-broker half: every ``@pytest.mark.integration``
test in this package works on a stream key it alone owns.
"""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime

import pytest
from co_core.effects.fetch import FetchContent, FetchResult
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.dead_letter import DeadLetterProvenance, split_dead_letter
from co_core.pure.adapters.bus.envelope import from_wire, to_wire
from co_core.pure.adapters.bus.streams import dlq_name
from co_core.pure.models.changes import (
    BlobAvailableEvent,
    CaptureViewport,
    CaptureWait,
    ContentCaptureCommand,
    ContentFetchCommand,
)
from co_core_sync.drivers.blobstore import LocalBlobStore

from src.core.config import get_settings
from src.storage.sweeper import BlobUsage
from src.worker.consumers import build_consumer
from src.worker.credentials import FetchCredentialTable
from src.worker.handler import build_handler
from src.worker.loop import FETCH_SPEC, FailureReport, process_message, run_loop
from src.worker.pacing import HostPacer

TOPIC = streams.CONTENT_FETCH
GROUP = "replicator.fetch"

# The bytes every byte-path test fetches. Shared so the handler's unit tests and
# the live end-to-end test agree on what a successful fetch returns.
BODY = b"<html>hello</html>"

# The URL the byte-path tests ask for. Distinct from any landing URL a
# FetchResult reports, so a handler echoing the request in place of the redirect
# target is visible rather than tautological.
URL = "https://example.test/a"

# The domain key the facts echo (#28). Deliberately unlike the default
# ``command_id`` in both prefix and shape: the two travel together on every fact,
# and an emit site that read the wrong attribute would be invisible if the tests
# gave them similar-looking values.
INFO_SOURCE_ID = "isrc-01JQ8Z"


def fetch_result(
    content: bytes = BODY,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    final_url: str | None = None,
) -> FetchResult:
    """A ``FetchResult`` as the co-core driver would return it.

    ``final_url`` defaults to ``None`` — the "driver did not report a landing
    URL" case (cannobserv#279), which is the one a handler could paper over by
    echoing the requested URL. Tests that care about the passthrough set it.
    """
    return FetchResult(
        content=content,
        status_code=status_code,
        headers={"content-type": "text/html"} if headers is None else headers,
        duration_ms=12,
        fetcher_used="http",
        final_url=final_url,
    )


class FakeFetcher:
    """Stands in for ``AsyncFetchDriver``, recording what it was asked for.

    The fetch stays faked even in the live-broker tests: they exist to prove the
    bus and storage behaviour against a real Redis, and a network dependency
    would make them flaky for no added signal.
    """

    def __init__(self, result: FetchResult | None = None, error: Exception | None = None) -> None:
        self._result = result if result is not None else fetch_result()
        self._error = error
        self.urls: list[str] = []
        # The whole effect, not only its URL: since #11 the handler also decides
        # what headers and timeout reach the driver, and those are only
        # observable here.
        self.effects: list[FetchContent] = []
        # The wait each command was bound to, when this fakes the browser (#285).
        self.waits: list = []

    def waiting(self, wait):
        """The browser fetcher's binding (#285): this fake ignores it, and records it."""
        self.waits.append(wait)
        return self

    async def execute(self, effect: FetchContent) -> FetchResult:
        self.urls.append(effect.url)
        self.effects.append(effect)
        if self._error is not None:
            raise self._error
        return self._result

    @property
    def effect(self) -> FetchContent:
        """The single effect this fetcher was asked for."""
        (effect,) = self.effects
        return effect


class Clock:
    """A monotonic clock the test advances by hand.

    Pacing is the one thing in the byte path whose whole behaviour is a duration,
    so every assertion about it would otherwise be a real sleep — slow, and flaky
    in exactly the direction that hides an off-by-one. Shared by the pacer's unit
    tests and the handler's, so both express a wait the same way.
    """

    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> Clock:
    return Clock()


def now() -> datetime:
    """A tz-aware UTC stamp — the only kind co-core's payloads accept.

    ``occurred_at`` is an ``AwareDatetime`` on every model since cannobserv#273;
    a naive value is rejected fail-loud rather than assumed to be UTC.
    """
    return datetime.now(UTC)


async def decoded_facts(client, topic: str) -> list:
    """Every payload on a fact stream, decoded the way a consumer would.

    Untyped on purpose: ``content.blobs`` carries **both** outcomes of a command
    since #9 (``blob_available`` and ``fetch_failed``), so a shared helper cannot
    assert one model. Callers that expect a single type ``isinstance``-check it
    themselves — ``from_wire``'s dispatch table is global and will decode any
    known event type off any topic.
    """
    payloads = []
    for message_id, fields in await client.xrange(topic):
        payloads.append(
            from_wire(
                {k.decode(): v.decode() for k, v in fields.items()},
                topic=topic,
                message_id=message_id.decode(),
            ).payload
        )
    return payloads


async def dlq_entries(
    client, topic: str = TOPIC
) -> list[tuple[dict[str, str], DeadLetterProvenance]]:
    """Every entry in ``<topic>.dlq``, split the way a drainer would (#116).

    co-core's ``split_dead_letter`` and not a hand-rolled key lookup, so the tests
    read provenance through the same function a triage tool is pointed at: a
    rename of the ``dlq.*`` fields breaks them rather than leaving them asserting
    keys nothing writes. The wire half is what ``dead_letter`` was handed, which
    is what lets a test pin that Replicator added nothing to the frame itself.
    """
    return [
        split_dead_letter({k.decode(): v.decode() for k, v in fields.items()})
        for _, fields in await client.xrange(dlq_name(topic))
    ]


def command(
    command_id: str = "cmd-1",
    url: str = URL,
    headers: dict[str, str] | None = None,
    timeout_seconds: float | None = None,
    info_source_id: str = INFO_SOURCE_ID,
    render: str | None = None,
    credential_headers: dict[str, str] | None = None,
    wait: dict | None = None,
) -> ContentFetchCommand:
    """A decoded ``content.fetch`` command, as the handler receives it.

    ``headers`` / ``timeout_seconds`` default to ``None`` — the omitted-field
    shape, which the contract says must behave exactly as it did before #11.

    ``info_source_id`` has no ``None`` shape to default to: co-core 0.8.0 makes it
    required, so every command the worker can ever decode carries one (#28).
    """
    return ContentFetchCommand(
        occurred_at=datetime.now(UTC),
        command_id=command_id,
        url=url,
        headers=headers,
        timeout_seconds=timeout_seconds,
        info_source_id=info_source_id,
        render=render,
        credential_headers=credential_headers,
        wait=wait,
    )


async def published_facts(client, topic: str = streams.CONTENT_BLOBS) -> list[BlobAvailableEvent]:
    """Decode the fact stream the way a downstream consumer would.

    The ``isinstance`` check is the assertion, not a type-checker appeasement:
    ``from_wire``'s dispatch table is global, so it happily decodes any known
    event type off any topic. A handler that published the wrong model to
    ``content.blobs`` would otherwise sail through every assertion below.
    """
    facts = []
    entries = await client.xrange(topic)
    for message_id, fields in entries:
        payload = from_wire(
            {k.decode(): v.decode() for k, v in fields.items()},
            topic=topic,
            message_id=message_id.decode(),
        ).payload
        assert isinstance(payload, BlobAvailableEvent)
        facts.append(payload)
    return facts


_UNSET = object()


@pytest.fixture
def handler(fake_redis, tmp_path):
    """The real handler over a real store and publisher, with the fetch faked."""

    def build(
        fetcher=None,
        blobs_topic: str | None = None,
        usage: BlobUsage | None = None,
        ceiling_bytes: int | None = _UNSET,
        browser_fetcher=None,
        pacer: HostPacer | None = None,
        credentials: FetchCredentialTable | None = None,
        completer=None,
    ):
        return build_handler(
            fetcher=fetcher or FakeFetcher(),
            store=LocalBlobStore(tmp_path, touch_on_rereference=True),
            client=fake_redis,
            settings=get_settings(),
            usage=usage,
            # `None` is a meaningful value here — it is what the object-store
            # backend passes — so the "caller said nothing" case needs a sentinel
            # of its own rather than borrowing it (#7).
            **({} if ceiling_bytes is _UNSET else {"ceiling_bytes": ceiling_bytes}),
            **({} if blobs_topic is None else {"blobs_topic": blobs_topic}),
            browser_fetcher=browser_fetcher,
            pacer=pacer,
            **({} if credentials is None else {"credentials": credentials}),
            **({} if completer is None else {"completer": completer}),
        )

    return build


def capture_command(
    command_id: str = "cap-1",
    url: str = URL,
    *,
    width: int = 1280,
    height: int = 800,
    full_page: bool = False,
    wait: dict | None = None,
    info_source_id: str = INFO_SOURCE_ID,
) -> ContentCaptureCommand:
    """A ``content.capture`` command as the consume path decodes it (#138).

    The canonical model, not the strict ``*Emit`` one, so a test can send what an
    issuer can but should not: a zero viewport, an unknown wait kind.
    """
    return ContentCaptureCommand(
        occurred_at=datetime(2026, 10, 25, tzinfo=UTC),
        command_id=command_id,
        url=url,
        info_source_id=info_source_id,
        viewport=CaptureViewport(width=width, height=height),
        full_page=full_page,
        wait=None if wait is None else CaptureWait(**wait),
    )


def make_command(
    command_id: str = "cmd-1",
    url: str = URL,
    headers: dict[str, str] | None = None,
    timeout_seconds: float | None = None,
    info_source_id: str = INFO_SOURCE_ID,
    credential_headers: dict[str, str] | None = None,
) -> dict[str, str]:
    """A well-formed ``content.fetch`` wire frame."""
    return to_wire(
        command(
            command_id,
            url,
            headers,
            timeout_seconds,
            info_source_id,
            credential_headers=credential_headers,
        )
    )


@pytest.fixture
async def scratch_topic(real_redis) -> AsyncGenerator[str]:
    """A per-test stream key on the scratch database, deleted afterwards.

    The uuid keeps concurrent runs (and a run that died before teardown) from
    colliding on a group whose PEL would otherwise leak into the next test.

    The DLQ goes with it. ``dead_letter`` XADDs to ``<topic>.dlq``, so a test
    that dead-letters anything creates a second key — one the session sweeper
    would eventually expire, but which has no reason to outlive the test that
    made it.
    """
    topic = f"replicator.itest.{uuid.uuid4().hex}"
    try:
        yield topic
    finally:
        await real_redis.delete(topic, dlq_name(topic))


@pytest.fixture
def worker_env(monkeypatch):
    """Pin the group and consumer name so assertions can name them literally.

    And shrink the poll window: fakeredis honours ``block`` (2.41.0, #262), so an
    empty-stream read waits it out, and the 5s default outlasts a loop test's
    deadline.
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_GROUP", GROUP)
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator@test")
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "50")
    get_settings.cache_clear()


@pytest.fixture
async def consumer(fake_redis, worker_env):
    """An ``AsyncBusConsumer`` on ``content.fetch`` with its group created."""
    consumer = build_consumer(fake_redis, get_settings())
    await consumer.ensure_group(start_id="0")
    return consumer


@pytest.fixture
def settings(worker_env):
    """Settings built from the same env the ``consumer`` fixture reads."""
    return get_settings()


async def unreachable_handler(command: ContentFetchCommand) -> None:
    """A handler the test asserts is never called."""
    raise AssertionError(f"handler must not run (got {command.command_id})")


class collected_reports:
    """A ``FailureReporter`` that records instead of publishing.

    Lower-case because it reads as a factory at the call site
    (``reports = collected_reports()``); the reporter seam is a callable, so the
    spy is one too. ``test_reporter.py`` covers what a real one puts on the wire.
    """

    def __init__(self) -> None:
        self.reports: list[FailureReport] = []

    async def __call__(self, report: FailureReport) -> None:
        self.reports.append(report)


async def process_one(
    fake_redis, consumer, settings, message, handler, reporter=None, spec=FETCH_SPEC
):
    """``process_message`` with the fixture wiring filled in.

    ``reporter`` defaults to a discarding one so the loop tests that predate #9
    stay about what they were about. Tests that assert on the fact pass a spy.

    ``spec`` defaults to the fetch stream because that is what every test in this
    package is about; a replicate loop test overrides it. The default lives here
    rather than on ``process_message`` deliberately — a production call site that
    forgot to say which stream it was consuming would otherwise silently consume
    the wrong one (#29).
    """
    return await process_message(
        message,
        client=fake_redis,
        consumer=consumer,
        group=GROUP,
        handler=handler,
        settings=settings,
        reporter=reporter if reporter is not None else collected_reports(),
        spec=spec,
    )


async def drive_loop(
    fake_redis,
    consumer,
    settings,
    handler,
    stop,
    deadline: float = 5,
    reporter=None,
    spec=FETCH_SPEC,
):
    """Run the loop to completion under a deadline, with the fixture wiring.

    The deadline is a test guard, not a feature of the loop: a loop that failed
    to notice ``stop`` would poll forever, and without it the suite would sit at
    pytest's 300s timeout instead. It counts in ``worker_env``'s short poll
    windows: fakeredis blocks for each one on an empty stream.
    """
    async with asyncio.timeout(deadline):
        await run_loop(
            client=fake_redis,
            consumer=consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            stop=stop,
            reporter=reporter if reporter is not None else collected_reports(),
            spec=spec,
        )


async def noop_handler(command: ContentFetchCommand) -> None:
    """A handler that succeeds without doing anything.

    Loop tests are about what the loop does with a handler's outcome, not about
    the byte path — that has its own tests in ``test_handler.py``.
    """


@pytest.fixture(autouse=True)
def _accepted_checkout(monkeypatch):
    """Every test runs as though this code were a release, unless it says otherwise.

    ``build_writers`` asks ``checkout_refusal`` before building a write identity
    (#52), and the honest answer here is a refusal — the suite runs from a
    checkout, never a release (#151). Left unpatched, every writer test would
    test the refusal instead of the writer.

    The guard's own behaviour is asserted deliberately, by the tests that patch
    this back to a refusal, and its verdict by ``tests/worker/test_checkout.py``
    against real files.
    """
    monkeypatch.setattr("src.worker.main.checkout_refusal", lambda: None)
