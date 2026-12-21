"""``media_stored`` / ``media_failed`` on ``content.artifacts`` (#362).

Round-tripped against co-core's models: published through the strict ``*Emit``
twins, read back with ``from_wire`` into the canonical events Archiver decodes.
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import from_wire
from co_core.pure.models.changes import ContentMediaCommand, MediaFailedEvent, MediaStoredEvent
from redis.exceptions import OutOfMemoryError

from src.core.errors import MediaReason
from src.worker.loop import MEDIA_SPEC, MediaFailureReport
from src.worker.media import Fetched, MediaOutcome, OutputResult
from src.worker.media_reporter import build_media_publisher, build_media_reporter
from src.worker.media_tools import Probe

ARTIFACTS = "replicator.test.artifacts"
MP3 = "a" * 64
OGG = "b" * 64
AT = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
TOOLS = {"ffmpeg": "6.1.1-3ubuntu5", "libopus": "libopus 1.4", "yt-dlp": "2026.12.12"}


def _command():
    return ContentMediaCommand(
        occurred_at=AT,
        command_id="01JMEDIA",
        url="https://tvw.org/watch/?eventID=2024011234",
        info_source_id="isrc-1",
        outputs=["audio_rendition", "analysis-audio/1", "full"],
        destination=None,
    )


def _fetched(sha=MP3, start=25_057):
    return Fetched(
        url="https://m-download.invintus.com/9375922947/h_audio.mp3",
        via="invintus",
        sha256=sha,
        size_bytes=1234,
        media_type="audio/mpeg",
        container_start_us=start,
        duration_us=7_213_440_000,
        fetched_at=AT,
        path=Path("/scratch/x"),
        probe=Probe(("mp3",), False, True, "mp3", None, start, 7_213_440_000),
    )


def _stored(output, fingerprint, source=MP3, method="fetched", uri="gs://b/k"):
    return OutputResult(
        output=output,
        status="stored",
        content_fingerprint=fingerprint,
        uri=uri,
        public_url="https://storage.googleapis.com/b/k",
        media_type="audio/mpeg",
        size_bytes=1234,
        source_sha256=source,
        method=method,
    )


async def facts_on(client, topic):
    return [
        from_wire(
            {k.decode(): v.decode() for k, v in fields.items()},
            topic=topic,
            message_id=mid.decode(),
        ).payload
        for mid, fields in await client.xrange(topic)
    ]


async def test_a_stored_outcome_round_trips_as_media_stored(fake_redis):
    outcome = MediaOutcome(
        tools=TOOLS,
        fetched=[_fetched(start=-7_000)],
        outputs=[
            _stored("audio_rendition", MP3),
            _stored("analysis-audio/1", OGG, method="encoded"),
            OutputResult(
                output="full", status="failed", reason=MediaReason.MEDIA_TOO_LARGE, detail="over"
            ),
        ],
    )

    await build_media_publisher(client=fake_redis, artifacts_topic=ARTIFACTS)(_command(), outcome)

    (fact,) = await facts_on(fake_redis, ARTIFACTS)
    assert isinstance(fact, MediaStoredEvent)
    assert fact.command_id == "01JMEDIA"
    assert fact.info_source_id == "isrc-1"
    assert fact.url == "https://tvw.org/watch/?eventID=2024011234"
    assert fact.tools == TOOLS
    assert fact.fetched[0].container_start_us == -7_000
    assert fact.fetched[0].duration_us == 7_213_440_000
    assert [o.status for o in fact.outputs] == ["stored", "stored", "failed"]
    assert fact.outputs[2].reason == "media_too_large"
    assert fact.outputs[1].method == "encoded"


async def test_nothing_stored_round_trips_as_a_terminal_media_failed_with_outputs(fake_redis):
    outcome = MediaOutcome(
        tools=TOOLS,
        fetched=[],
        outputs=[
            OutputResult(
                output="audio_rendition",
                status="failed",
                reason=MediaReason.ORIGIN_REFUSED,
                status_code=429,
            ),
            OutputResult(
                output="analysis-audio/1", status="failed", reason=MediaReason.ORIGIN_REFUSED
            ),
            OutputResult(output="full", status="not_applicable", reason=MediaReason.NO_RENDITION),
        ],
    )

    await build_media_publisher(client=fake_redis, artifacts_topic=ARTIFACTS)(_command(), outcome)

    (fact,) = await facts_on(fake_redis, ARTIFACTS)
    assert isinstance(fact, MediaFailedEvent)
    assert fact.terminal is True
    # The first failed output's reason, and its status.
    assert fact.reason == "origin_refused"
    assert fact.status_code == 429
    assert [o.output for o in fact.outputs] == ["audio_rendition", "analysis-audio/1", "full"]


async def test_a_failure_report_becomes_a_terminal_media_failed_with_no_outputs(fake_redis):
    report = build_media_reporter(client=fake_redis, artifacts_topic=ARTIFACTS)

    await report(
        MediaFailureReport(
            command_id="01JMEDIA",
            url="https://x",
            info_source_id="isrc-1",
            reason=MediaReason.ALIAS_UNKNOWN,
            detail="no alias",
        )
    )

    (fact,) = await facts_on(fake_redis, ARTIFACTS)
    assert isinstance(fact, MediaFailedEvent)
    assert fact.terminal is True
    assert fact.reason == "alias_unknown"
    assert fact.outputs is None


async def test_a_failed_failure_publish_is_swallowed(fake_redis, monkeypatch):
    async def oom(*args, **kwargs):
        raise OutOfMemoryError("OOM")

    monkeypatch.setattr(fake_redis, "xadd", oom)

    await build_media_reporter(client=fake_redis, artifacts_topic=ARTIFACTS)(
        MediaFailureReport(command_id="c", url="u", info_source_id="i", reason="x")
    )


async def test_a_failed_outcome_publish_is_raised(fake_redis, monkeypatch):
    """The redelivery stores nothing new and publishes again."""

    async def oom(*args, **kwargs):
        raise OutOfMemoryError("OOM")

    monkeypatch.setattr(fake_redis, "xadd", oom)
    outcome = MediaOutcome(
        tools=TOOLS, fetched=[_fetched()], outputs=[_stored("audio_rendition", MP3)]
    )

    with pytest.raises(OutOfMemoryError):
        await build_media_publisher(client=fake_redis, artifacts_topic=ARTIFACTS)(
            _command(), outcome
        )


async def test_the_default_topic_is_content_artifacts(fake_redis):
    outcome = MediaOutcome(
        tools=TOOLS, fetched=[_fetched()], outputs=[_stored("audio_rendition", MP3)]
    )

    await build_media_publisher(client=fake_redis)(_command(), outcome)

    assert await fake_redis.xlen(streams.CONTENT_ARTIFACTS) == 1


def test_the_spec_names_the_media_stream_and_its_own_dedupe_segment():
    assert MEDIA_SPEC.label == "content.media"
    assert MEDIA_SPEC.dedupe_key("c1") == "replicator:cmd:media:c1"
    report = MEDIA_SPEC.build_report(
        _command(), reason="alias_unknown", status_code=None, attempts=2, detail="d"
    )
    assert report == MediaFailureReport(
        command_id="01JMEDIA",
        url=_command().url,
        info_source_id="isrc-1",
        reason="alias_unknown",
        attempts=2,
        detail="d",
    )


# kept_uri (#388): carried on every kept output, stored or not, through the strict Emit.

KEPT = f"gs://co-gcs-example-permanent/blobs/{MP3}.bin"


async def test_a_stored_kept_output_carries_its_permanent_copy(fake_redis):
    """Without the pass-through, the Emit defaults kept_uri to null and the field is dropped."""
    outcome = MediaOutcome(
        tools=TOOLS,
        fetched=[_fetched()],
        outputs=[
            OutputResult(
                output="audio_rendition",
                status="stored",
                content_fingerprint=MP3,
                uri="gs://b/k",
                public_url="https://storage.googleapis.com/b/k",
                media_type="audio/mpeg",
                size_bytes=1234,
                source_sha256=MP3,
                method="fetched",
                kept_uri=KEPT,
            ),
            _stored("analysis-audio/1", OGG, method="encoded"),
        ],
    )

    await build_media_publisher(client=fake_redis, artifacts_topic=ARTIFACTS)(_command(), outcome)

    (fact,) = await facts_on(fake_redis, ARTIFACTS)
    assert isinstance(fact, MediaStoredEvent)
    assert [o.kept_uri for o in fact.outputs] == [KEPT, None]


async def test_a_failed_destination_copy_still_names_its_kept_copy_on_media_failed(fake_redis):
    """The bytes are kept either way; an issuer reading kept_uri only on stored loses them."""
    outcome = MediaOutcome(
        tools=TOOLS,
        fetched=[_fetched()],
        outputs=[
            OutputResult(
                output="audio_rendition",
                status="failed",
                reason=MediaReason.PROVIDER_DISABLED,
                detail="refused (403)",
                kept_uri=KEPT,
            ),
        ],
    )

    await build_media_publisher(client=fake_redis, artifacts_topic=ARTIFACTS)(_command(), outcome)

    (fact,) = await facts_on(fake_redis, ARTIFACTS)
    assert isinstance(fact, MediaFailedEvent)
    assert fact.outputs[0].kept_uri == KEPT
    assert fact.outputs[0].content_fingerprint is None
