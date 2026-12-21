"""``media_stored`` and ``media_failed`` on ``content.artifacts`` (#362).

The capture reporter's shape, with co-core's ``*Emit`` twins doing the checking:
a stored output without its address, a ``source_sha256`` naming nothing fetched,
or a fetched file with no bytes is refused here rather than decoded downstream.

Two publishers, as for capture:

- :func:`build_media_publisher`: the handler's, once outputs were tried.
  ``media_stored`` when any output stored (always terminal), otherwise a terminal
  ``media_failed`` that carries the outputs and takes its ``reason`` and
  ``status_code`` from the first failed one. It raises on a failed publish: the
  redelivery stores nothing new (every key is content-addressed) and publishes again.
- :func:`build_media_reporter`: the loop's, for a command refused before any output
  was tried. It publishes no outputs, and it swallows a failed publish, since the
  dead-letter happens anyway.
"""

from datetime import UTC, datetime

from co_core.effects.bus import BusPublish
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import to_wire
from co_core.pure.models.changes import (
    ContentMediaCommand,
    MediaFailedEmit,
    MediaFetchedEmit,
    MediaOutputResultEmit,
    MediaStoredEmit,
)
from co_core_aio.bus import AsyncBusPublisher
from redis.asyncio import Redis

from src.core.logging import get_logger
from src.worker.loop import FailureReporter, MediaFailureReport
from src.worker.media import FAILED, Fetched, MediaOutcome, MediaPublisher, OutputResult

logger = get_logger(__name__)


def _fetched(entry: Fetched) -> MediaFetchedEmit:
    return MediaFetchedEmit(
        url=entry.url,
        via=entry.via,
        sha256=entry.sha256,
        size_bytes=entry.size_bytes,
        media_type=entry.media_type,
        container_start_us=entry.container_start_us,
        duration_us=entry.duration_us,
        fetched_at=entry.fetched_at,
    )


def _output(result: OutputResult) -> MediaOutputResultEmit:
    return MediaOutputResultEmit(
        output=result.output,
        status=result.status,
        content_fingerprint=result.content_fingerprint,
        uri=result.uri,
        public_url=result.public_url,
        media_type=result.media_type,
        size_bytes=result.size_bytes,
        source_sha256=result.source_sha256,
        method=result.method,
        reason=None if result.reason is None else str(result.reason),
        detail=result.detail,
        # Independent of status (#388): passed whenever set, or the Emit drops it.
        kept_uri=result.kept_uri,
    )


def build_media_publisher(
    *,
    client: Redis,
    artifacts_topic: str = streams.CONTENT_ARTIFACTS,
) -> MediaPublisher:
    """Publish the fact for a command whose outputs were tried. Raised on failure."""
    publisher = AsyncBusPublisher(client)

    async def publish(command: ContentMediaCommand, outcome: MediaOutcome) -> None:
        outputs = [_output(o) for o in outcome.outputs]
        event: MediaStoredEmit | MediaFailedEmit
        if outcome.stored:
            event = MediaStoredEmit(
                occurred_at=datetime.now(UTC),
                command_id=command.command_id,
                url=command.url,
                # Copied across, never read (#28).
                info_source_id=command.info_source_id,
                tools=outcome.tools,
                fetched=[_fetched(f) for f in outcome.fetched],
                outputs=outputs,
            )
        else:
            first = next((o for o in outcome.outputs if o.status == FAILED), outcome.outputs[0])
            event = MediaFailedEmit(
                occurred_at=datetime.now(UTC),
                command_id=command.command_id,
                url=command.url,
                # Copied across, never read (#28).
                info_source_id=command.info_source_id,
                reason=str(first.reason),
                terminal=True,
                status_code=first.status_code,
                detail=first.detail,
                outputs=outputs,
            )
        await publisher.execute(BusPublish(artifacts_topic, to_wire(event)))

    return publish


def build_media_reporter(
    *,
    client: Redis,
    artifacts_topic: str = streams.CONTENT_ARTIFACTS,
) -> FailureReporter[MediaFailureReport]:
    """Publish ``media_failed`` as the loop closes a command it refused."""
    publisher = AsyncBusPublisher(client)

    async def report(failure: MediaFailureReport) -> None:
        event = MediaFailedEmit(
            occurred_at=datetime.now(UTC),
            command_id=failure.command_id,
            url=failure.url,
            # Copied across, never read (#28).
            info_source_id=failure.info_source_id,
            reason=failure.reason,
            # The loop builds a report only where it has stopped retrying.
            terminal=True,
            status_code=failure.status_code,
            attempts=failure.attempts,
            detail=failure.detail,
        )
        try:
            await publisher.execute(BusPublish(artifacts_topic, to_wire(event)))
        except Exception as exc:
            logger.error(
                "failed to publish media_failed — this command closes silently",
                extra={
                    "command_id": failure.command_id,
                    "reason": failure.reason,
                    "error": f"{type(exc).__name__}: {exc}",
                    "detail": "the dead-letter still happens; the issuer's reaper is the backstop",
                },
            )
            return
        logger.info(
            "published media_failed",
            extra={"command_id": failure.command_id, "reason": failure.reason},
        )

    return report
