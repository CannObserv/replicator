"""The ``content.media`` handler: fetch once, keep each output, publish one fact (#362).

The shape is archiver#410's decision (§§2–7), as co-core 0.54.10 built it (#861), and
0.54.12 extended it with the kept originals (#388, cannobserv#884):

1. **Refuse before anything is fetched**: the outputs (``check_outputs``), the
   keep-originals opt-in (``check_keep``), then the destination's alias, provider,
   writer, stems and ``object_options``, then the source
   (``classify_source``). Each is decided against host config or the message alone,
   so a refused command costs no request. Order is replicate's.
2. **Fetch only what the outputs need**, into one scratch directory per command,
   inside one deadline (``REPLICATOR_MEDIA_MAX_SECONDS``). TVW goes through Invintus,
   never its watch page; YouTube through yt-dlp behind the SOCKS guard; anything else
   over plain HTTP behind the destination guard.
3. **Each output stands alone.** A file over the ceiling fails the outputs that need
   it, and the rest still store (§5's 14-hour example). ``full``, ``audio_track`` and
   ``audio_rendition`` go to ``<stem>-<sha256>.<ext>`` under the destination's alias;
   ``analysis-audio/1`` goes to the permanent store at ``uri_for(digest)``, adopted
   from the Gate B cache when its source matches (§8), otherwise encoded. With
   ``keep_originals``, a kept output is uploaded once to the permanent store at
   ``uri_for(digest)``, then copied server-side to its destination key; the result
   carries ``kept_uri`` whatever the copy's outcome (#388).
4. **Store, then publish.** ``media_stored`` if any output stored, else a terminal
   ``media_failed`` carrying the outputs. Both are the handler's to publish, so the
   loop acks either way; a refusal in step 1 is the loop's ``PermanentError`` path.

**A stop abandons the command, and keeps its scratch** (#371). The work runs as a
task raced against the stop event: on a stop it is cancelled, its subprocesses
killed, and the entry left pending with no fact. Its scratch directory stays for the
next delivery, which the media loop's boot pass makes immediate: whole files are
re-hashed instead of fetched, partials resume, an upload resumes its session.
Published, the fact clears the directory; a transient failure with no stop clears it
too, since its reclaim is hours away. **The deadline closes it**: outputs not stored
by then fail ``deadline_exceeded``, and the fact is published as above.
"""

import asyncio
import re
import shutil
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

from co_core.pure.models.changes import ContentMediaCommand
from co_core.pure.util.blobstore import BlobStore
from co_core.pure.util.files import extension_for_media_type

from src.core.errors import (
    MediaReason,
    PermanentMediaError,
    PermanentReplicateError,
    TransientMediaError,
)
from src.core.logging import get_logger
from src.worker.aliases import AliasTable
from src.worker.media_fetch import Downloaded, FileFailed, MediaFetcher
from src.worker.media_plan import (
    ANALYSIS,
    AUDIO_RENDITION,
    AUDIO_TRACK,
    FULL,
    KEPT,
    Drive,
    Http,
    Invintus,
    Keep,
    Source,
    YouTube,
    check_keep,
    check_outputs,
    classify_source,
)
from src.worker.media_store import (
    ChunkedWriter,
    Copier,
    Digests,
    SeedIndex,
    adopt,
    file_digests,
)
from src.worker.media_tools import (
    ANALYSIS_MEDIA_TYPE,
    FfmpegPlan,
    Probe,
    ToolError,
    analysis_argv,
    audio_copy_plan,
    cancel_and_wait,
    media_type_for,
    probe,
    remux_plan,
    run_tool,
)
from src.worker.media_youtube import YtFormat, YtPlan, youtube_download, youtube_plan
from src.worker.replicate import gcs_object_options, validate_destination

logger = get_logger(__name__)

STORED, FAILED, NOT_APPLICABLE = "stored", "failed", "not_applicable"
# Touched in a command's scratch directory as each delivery begins: what boot's reap
# ages it by (#371).
STARTED_MARKER = ".started"
_SAFE_DIR = re.compile(r"[^A-Za-z0-9_.-]")


@dataclass(frozen=True, slots=True)
class Fetched:
    """One file as received: a ``fetched[]`` entry, and where it sits on scratch."""

    url: str
    via: str
    sha256: str
    size_bytes: int
    media_type: str
    container_start_us: int | None
    duration_us: int | None
    fetched_at: datetime
    path: Path
    probe: Probe


@dataclass(frozen=True, slots=True)
class OutputResult:
    """What became of one requested output: stored with its address, or a reason."""

    output: str
    status: str
    content_fingerprint: str | None = None
    uri: str | None = None
    public_url: str | None = None
    media_type: str | None = None
    size_bytes: int | None = None
    source_sha256: str | None = None
    method: str | None = None
    reason: str | None = None
    detail: str | None = None
    status_code: int | None = None
    # The permanent copy (#388), independent of ``status``: a failed destination copy
    # still names it, because the bytes are kept either way.
    kept_uri: str | None = None


@dataclass(slots=True)
class MediaOutcome:
    """Everything one command's fact says beyond its echo."""

    tools: dict[str, str]
    fetched: list[Fetched] = field(default_factory=list)
    outputs: list[OutputResult] = field(default_factory=list)

    @property
    def stored(self) -> bool:
        return any(o.status == STORED for o in self.outputs)


type MediaPublisher = Callable[[ContentMediaCommand, MediaOutcome], Awaitable[None]]
type MediaHandler = Callable[[ContentMediaCommand], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class Destination:
    """The refused-or-resolved destination: a writer, one key prefix per kept output, options."""

    writer: ChunkedWriter
    keys: Mapping[str, str]
    options: Mapping[str, str | None]


@dataclass(frozen=True, slots=True)
class Analysis:
    """Where the analysis copy goes, and the Gate B cache it may be adopted from."""

    store: BlobStore
    seed: SeedIndex
    copier: Copier
    source_md5: Callable[[str, str], Awaitable[str | None]]
    store_key: Callable[[str], str]
    timeout_seconds: int


@dataclass(frozen=True, slots=True)
class Kept:
    """The permanent bucket's own writer, for keeping the originals (#388).

    Under the worker's identity, not an alias's: the permanent store is this host's.
    ``key_for`` is the permanent store's, so a kept copy lands at ``uri_for``'s one
    ``blobs/<sha256>.bin`` layout, where every reader of that store looks.
    """

    writer: ChunkedWriter
    bucket: str
    key_for: Callable[[str], str]


@dataclass(frozen=True, slots=True)
class Tools:
    """The subprocess seams, real by default, so the handler is testable without ffmpeg."""

    run: Callable[..., Awaitable[bytes]] = run_tool
    probe: Callable[[Path], Awaitable[Probe]] = probe
    versions: Callable[[], Awaitable[dict[str, str]]] | None = None


def _failed(
    output: str, reason: str, detail: str | None = None, status_code: int | None = None
) -> OutputResult:
    return OutputResult(
        output=output,
        status=FAILED,
        reason=reason,
        detail=(detail or "")[:500] or None,
        status_code=status_code,
    )


def _not_applicable(output: str, reason: MediaReason) -> OutputResult:
    return OutputResult(output=output, status=NOT_APPLICABLE, reason=reason)


def _from_file_failure(output: str, exc: FileFailed) -> OutputResult:
    return _failed(output, exc.reason, str(exc), exc.status_code)


def build_media_handler(
    *,
    fetcher: MediaFetcher,
    aliases: AliasTable,
    writers: Mapping[str, ChunkedWriter],
    analysis: Analysis,
    scratch_dir: Path,
    deadline_seconds: float,
    complete: MediaPublisher,
    stop: asyncio.Event,
    tools: Tools | None = None,
    kept: Kept | None = None,
) -> MediaHandler:
    """Wire the media path. ``writers`` is keyed by alias, as replicate's are (CR #26).

    ``kept`` is the permanent bucket's writer (#388), ``None`` where boot could not
    build one: a command that asks to keep a kept output then retries, never files
    without its copy.
    """
    tools = tools or Tools()
    versions_cache: dict[str, str] = {}

    async def tool_versions() -> dict[str, str]:
        if not versions_cache and tools.versions is not None:
            try:
                versions_cache.update(await tools.versions())
            except Exception as exc:
                # Asked again on the next command; never a reason to fail this one (CR 2).
                logger.error(
                    "could not read the media tool versions; the fact says unknown",
                    extra={"error": f"{type(exc).__name__}: {exc}"},
                )
        return dict(versions_cache) or {
            "ffmpeg": "unknown",
            "libopus": "unknown",
            "yt-dlp": "unknown",
        }

    async def handle(command: ContentMediaCommand) -> None:
        started = time.monotonic()
        outputs = check_outputs(command)
        originals = check_keep(command)
        destination = _resolve_destination(command, aliases, writers)
        source = classify_source(command.url)
        if isinstance(source, Drive):
            raise PermanentMediaError(
                "no gdrive-<role> binding is provisioned on this host, so a Drive source "
                "can't be fetched",
                reason=MediaReason.ALIAS_UNKNOWN,
            )
        if originals is not None and kept is None and KEPT & set(outputs):
            # After every refusal, so a malformed command still closes; before any request.
            raise TransientMediaError(
                "keep_originals is set but this worker has no permanent-store writer; "
                "boot logged why"
            )
        # Never emptied on entry: what a stopped delivery kept is this one's head start.
        workdir = await asyncio.to_thread(
            _open_workdir, scratch_dir / _SAFE_DIR.sub("_", command.command_id)[:120]
        )
        outcome = MediaOutcome(tools=await tool_versions())
        results: dict[str, OutputResult] = {}
        # Each output's permanent copy, recorded once it exists: the deadline's fill-in
        # must still report it, copied to the destination or not (#388 decision 2).
        kept_uris: dict[str, str] = {}
        run = _Run(
            fetcher,
            tools,
            analysis,
            destination,
            workdir,
            outputs,
            outcome,
            results,
            originals,
            kept,
            kept_uris,
        )
        keep = False
        try:
            await _race_stop(run.go(source), stop, deadline_seconds)
        except _DeadlinePassed:
            logger.warning(
                "a media command reached its deadline", extra={"command_id": command.command_id}
            )
        except asyncio.CancelledError:
            keep = True
            raise
        except TransientMediaError:
            keep = stop.is_set()
            raise
        finally:
            if keep:
                logger.info(
                    "kept a stopped media command's scratch for its next delivery",
                    extra={"command_id": command.command_id},
                )
            else:
                await asyncio.to_thread(shutil.rmtree, workdir, ignore_errors=True)
        detail = f"REPLICATOR_MEDIA_MAX_SECONDS ({deadline_seconds:g} s) passed first"
        outcome.outputs = [
            results.get(o)
            or replace(_failed(o, MediaReason.DEADLINE_EXCEEDED, detail), kept_uri=kept_uris.get(o))
            for o in outputs
        ]
        await complete(command, outcome)
        logger.info(
            "published a media fact",
            extra={
                "command_id": command.command_id,
                "event_type": "media_stored" if outcome.stored else "media_failed",
                "outputs": {o.output: o.reason or o.method for o in outcome.outputs},
                "fetched": len(outcome.fetched),
                "duration_ms": round((time.monotonic() - started) * 1000, 1),
            },
        )

    return handle


def _open_workdir(workdir: Path) -> Path:
    """The command's directory, 0700, its delivery marker touched (#371).

    0700 because an upload session kept in it authorizes that upload by itself. The
    marker is what boot's reap ages the directory by.
    """
    workdir.mkdir(mode=0o700, parents=True, exist_ok=True)
    workdir.chmod(0o700)
    (workdir / STARTED_MARKER).touch()
    return workdir


# How long a stop or the deadline waits for cancelled work to unwind. ``run_tool``
# kills its process group at once, so this is a bound on a misbehaving step, never the
# expected wait; inside the unit's stop budget (DEPLOYMENT.md).
CANCEL_GRACE_SECONDS = 30.0


class _DeadlinePassed(Exception):
    """The command's own deadline. Never a ``TimeoutError`` the work raised (CR 1)."""


async def _race_stop(work: Awaitable[None], stop: asyncio.Event, deadline: float) -> None:
    """``work`` under the deadline; a stop cancels it and leaves the command pending.

    Raises :class:`_DeadlinePassed` when the deadline fires: a ``TimeoutError`` from
    inside the work is the work's own failure and propagates as itself.
    """
    task = asyncio.ensure_future(work)
    stopping = asyncio.ensure_future(stop.wait())
    try:
        async with asyncio.timeout(deadline):
            done, _ = await asyncio.wait({task, stopping}, return_when=asyncio.FIRST_COMPLETED)
    except TimeoutError:
        await _abandon(task, "the deadline")
        raise _DeadlinePassed from None
    except asyncio.CancelledError:
        # Cancelled ourselves (the loop shutting down): the work unwinds, bounded, before
        # the caller clears the scratch directory it is still writing in (CR 19).
        await _abandon(task, "the handler's cancellation")
        raise
    finally:
        stopping.cancel()
        if not task.done():
            task.cancel()
    if task in done:
        task.result()
        return
    await _abandon(task, "a stop")
    raise TransientMediaError("the worker is stopping; the media command stays pending")


async def _abandon(task: asyncio.Future, why: str) -> None:
    """Cancel the work and wait a bounded grace for it (CR 3): a stop always returns."""
    if not await cancel_and_wait(task, CANCEL_GRACE_SECONDS):
        logger.error(
            "cancelled media work did not finish within its grace; abandoning it",
            extra={"why": why, "grace_seconds": CANCEL_GRACE_SECONDS},
        )


def _resolve_destination(
    command: ContentMediaCommand, aliases: AliasTable, writers: Mapping[str, ChunkedWriter]
) -> Destination | None:
    """replicate's refusal order: alias, provider, writer, every stem, then the options."""
    destination = command.destination
    if destination is None:
        return None
    binding = aliases.resolve(destination.credentials_alias)
    if binding is None:
        raise PermanentMediaError(
            "the destination's alias is not provisioned on this host",
            reason=MediaReason.ALIAS_UNKNOWN,
        )
    if destination.provider != "gcs" or binding.provider != destination.provider:
        raise PermanentMediaError(
            f"provider {destination.provider!r} is not one this host writes media to",
            reason=MediaReason.PROVIDER_DISABLED,
        )
    writer = writers.get(destination.credentials_alias)
    if writer is None:
        raise PermanentMediaError(
            "no gcs writer is enabled on this host for the destination's alias",
            reason=MediaReason.PROVIDER_DISABLED,
        )
    keys = {}
    for output, stem in destination.stems.items():
        try:
            keys[output] = validate_destination(stem, binding=binding)
        except PermanentReplicateError as exc:
            raise PermanentMediaError(
                f"the {output} stem: {exc}", reason=MediaReason.INVALID_DESTINATION
            ) from exc
    try:
        options = gcs_object_options(destination.object_options)
    except PermanentReplicateError as exc:
        raise PermanentMediaError(str(exc), reason=MediaReason.INVALID_DESTINATION) from exc
    return Destination(writer=writer, keys=keys, options=options)


class _Run:
    """One command's fetch-and-store, writing each output's result as soon as it is known."""

    def __init__(
        self,
        fetcher: MediaFetcher,
        tools: Tools,
        analysis: Analysis,
        destination: Destination | None,
        workdir: Path,
        outputs: tuple[str, ...],
        outcome: MediaOutcome,
        results: dict[str, OutputResult],
        keep: Keep | None = None,
        kept: Kept | None = None,
        kept_uris: dict[str, str] | None = None,
    ) -> None:
        self.keep = keep
        self.kept = kept
        self.kept_uris = {} if kept_uris is None else kept_uris
        self.fetcher = fetcher
        self.tools = tools
        self.analysis = analysis
        self.destination = destination
        self.workdir = workdir
        self.wanted = set(outputs)
        self.outcome = outcome
        self.results = results

    async def go(self, source: Source) -> None:
        if not isinstance(source, Invintus):
            # Only Invintus publishes a separate audio download. Decided before any
            # fetch, so a failed one never becomes the rendition's reason (CR 8), and a
            # rendition alone costs no request (CR 4).
            if AUDIO_RENDITION in self.wanted:
                self._set(_not_applicable(AUDIO_RENDITION, MediaReason.NO_RENDITION))
            if not self.wanted & {FULL, AUDIO_TRACK, ANALYSIS}:
                return
        if isinstance(source, Invintus):
            await self._invintus(source)
        elif isinstance(source, YouTube):
            await self._youtube(source)
        elif isinstance(source, Http):
            await self._single(await self._get(source.url, "single", via="http", refuse_html=True))

    # Fetching.

    async def _keep(self, downloaded: Downloaded, via: str) -> Fetched:
        """Probe what arrived and record it in ``fetched``; unreadable bytes fail the file."""
        if downloaded.size_bytes < 1:
            raise FileFailed(
                f"{downloaded.url[:200]} answered an empty body",
                reason=MediaReason.MEDIA_UNREADABLE,
            )
        try:
            probed = await self.tools.probe(downloaded.path)
        except ToolError as exc:
            raise FileFailed(
                f"ffprobe can't read {downloaded.url[:200]}: {exc}",
                reason=MediaReason.MEDIA_UNREADABLE,
            ) from exc
        header = (downloaded.content_type or "").split(";")[0].strip().lower()
        fetched = Fetched(
            url=downloaded.url,
            via=via,
            sha256=downloaded.sha256,
            size_bytes=downloaded.size_bytes,
            media_type=media_type_for(probed) or header or "application/octet-stream",
            container_start_us=probed.start_us,
            duration_us=probed.duration_us,
            fetched_at=downloaded.fetched_at,
            path=downloaded.path,
            probe=probed,
        )
        self.outcome.fetched.append(fetched)
        return fetched

    async def _get(
        self, url: str, name: str, *, via: str, refuse_html: bool = False
    ) -> Fetched | FileFailed:
        try:
            downloaded = await self.fetcher.download(
                url, self.workdir / name, refuse_html=refuse_html
            )
            return await self._keep(downloaded, via)
        except FileFailed as exc:
            return exc

    async def _invintus(self, source: Invintus) -> None:
        media = await self.fetcher.resolve_invintus(source)
        wanted = self.wanted
        audio: Fetched | FileFailed | None = None
        if AUDIO_RENDITION in wanted or ANALYSIS in wanted:
            audio = await self._get(media.audio_url, "rendition.mp3", via="invintus")
        no_rendition = isinstance(audio, FileFailed) and audio.status_code in (403, 404, 410)
        if AUDIO_RENDITION in wanted:
            if no_rendition:
                self._set(_not_applicable(AUDIO_RENDITION, MediaReason.NO_RENDITION))
            elif isinstance(audio, FileFailed):
                self._set(_from_file_failure(AUDIO_RENDITION, audio))
            elif audio is not None:
                await self._store_kept(
                    AUDIO_RENDITION, audio, audio.path, audio.media_type, "fetched"
                )
        if ANALYSIS in wanted and isinstance(audio, Fetched):
            await self._store_analysis(audio)
        video_needed = (
            FULL in wanted
            or AUDIO_TRACK in wanted
            or (ANALYSIS in wanted and ANALYSIS not in self.results)
        )
        if not video_needed:
            return
        if media.video_url is None:
            video: Fetched | FileFailed = FileFailed(
                "the Invintus lookup names no video download",
                reason=MediaReason.EXTRACTOR_FAILED,
            )
        else:
            video = await self._get(media.video_url, "video.mp4", via="invintus")
        await self._from_video(video)

    async def _from_video(self, video: Fetched | FileFailed) -> None:
        """``full`` as fetched, ``audio_track`` as a stream copy, and the analysis copy if owed."""
        if isinstance(video, FileFailed):
            for output in (FULL, AUDIO_TRACK, ANALYSIS):
                if output in self.wanted and output not in self.results:
                    self._set(_from_file_failure(output, video))
            return
        if FULL in self.wanted:
            await self._store_kept(FULL, video, video.path, video.media_type, "fetched")
        if AUDIO_TRACK in self.wanted:
            await self._audio_track_from(video)
        if ANALYSIS in self.wanted and ANALYSIS not in self.results:
            if not video.probe.has_audio:
                self._set(
                    _failed(
                        ANALYSIS, MediaReason.MEDIA_UNREADABLE, "the source has no audio stream"
                    )
                )
            else:
                await self._store_analysis(video)

    async def _audio_track_from(self, video: Fetched) -> None:
        if not video.probe.has_video:
            self._set(_not_applicable(AUDIO_TRACK, MediaReason.SOURCE_IS_AUDIO))
            return
        if not video.probe.has_audio:
            self._set(
                _failed(AUDIO_TRACK, MediaReason.MEDIA_UNREADABLE, "the video has no audio stream")
            )
            return
        out = self.workdir / "audio_track"
        plan = audio_copy_plan(video.probe, video.path, out)
        if plan is None:
            self._set(
                _failed(
                    AUDIO_TRACK,
                    MediaReason.MEDIA_UNREADABLE,
                    f"no kept container holds {video.probe.audio_codec}",
                )
            )
            return
        await self._derive_and_store(
            AUDIO_TRACK, video, plan, "stream_copy", estimate=video.size_bytes // 4
        )

    async def _single(self, file: Fetched | FileFailed) -> None:
        """One file serves every output: plain HTTP, or a YouTube video with no split formats."""
        await self._from_video(file)

    async def _youtube(self, source: YouTube) -> None:
        try:
            plan = await youtube_plan(self.fetcher, source, self.workdir, runner=self.tools.run)
        except FileFailed as exc:
            for output in self.wanted:
                self._set(_from_file_failure(output, exc))
            return
        if plan.single is not None:
            await self._single(await self._yt_get(source, plan, plan.single, "single"))
            return
        assert plan.video is not None and plan.audio is not None
        audio: Fetched | FileFailed | None = None
        if self.wanted & {FULL, AUDIO_TRACK, ANALYSIS}:
            audio = await self._yt_get(source, plan, plan.audio, "audio")
        if isinstance(audio, FileFailed):
            for output in self.wanted & {FULL, AUDIO_TRACK, ANALYSIS}:
                self._set(_from_file_failure(output, audio))
            return
        assert audio is not None
        if AUDIO_TRACK in self.wanted:
            await self._store_kept(AUDIO_TRACK, audio, audio.path, audio.media_type, "fetched")
        if ANALYSIS in self.wanted:
            await self._store_analysis(audio)
        if FULL in self.wanted:
            video = await self._yt_get(source, plan, plan.video, "video")
            if isinstance(video, FileFailed):
                self._set(_from_file_failure(FULL, video))
                return
            remux = remux_plan(
                video.probe.video_codec,
                audio.probe.audio_codec,
                video.path,
                audio.path,
                self.workdir / "full",
            )
            await self._derive_and_store(
                FULL, video, remux, "remux", estimate=video.size_bytes + audio.size_bytes
            )

    async def _yt_get(
        self, source: YouTube, plan: YtPlan, fmt: YtFormat, name: str
    ) -> Fetched | FileFailed:
        try:
            downloaded = await youtube_download(
                self.fetcher, source, plan, fmt, self.workdir / name, runner=self.tools.run
            )
            return await self._keep(downloaded, "youtube")
        except FileFailed as exc:
            return exc

    # Storing.

    def _set(self, result: OutputResult) -> None:
        self.results.setdefault(result.output, result)

    async def _derive_and_store(
        self, output: str, source: Fetched, plan: FfmpegPlan, method: str, *, estimate: int
    ) -> None:
        try:
            # Held for the encode (#370): its output grows where ``free`` sees it twice,
            # an over-count of at most this estimate, and never an under-count.
            with self.fetcher.room(self.workdir, estimate):
                await self.tools.run(plan.argv)
        except ToolError as exc:
            self._set(_failed(output, MediaReason.MEDIA_UNREADABLE, str(exc)))
            return
        out = Path(plan.argv[-1])
        await self._store_kept(output, source, out, plan.media_type, method)

    async def _store_kept(
        self, output: str, source: Fetched, path: Path, media_type: str, method: str
    ) -> None:
        if media_type_is_unkept(media_type):
            self._set(
                _failed(
                    output,
                    MediaReason.MEDIA_UNREADABLE,
                    f"{media_type} is not a container this service keeps",
                )
            )
            return
        assert self.destination is not None
        digests = await file_digests(path)
        extension = extension_for_media_type(media_type)
        key = f"{self.destination.keys[output]}-{digests.sha256}.{extension}"
        kept_uri: str | None = None
        try:
            if self.keep is None:
                written = await self.destination.writer.write_if_absent(
                    key,
                    path,
                    content_type=media_type,
                    digests=digests,
                    session_file=path.with_name(f"{path.name}.upload.json"),
                    options=self.destination.options,
                )
            else:
                # Permanent first, then the destination by server-side copy (decision 3).
                kept_name, kept_uri = await self._keep_original(path, media_type, digests)
                self.kept_uris[output] = kept_uri
                assert self.kept is not None
                written = await self.destination.writer.copy_if_absent(
                    key,
                    source_bucket=self.kept.bucket,
                    source_name=kept_name,
                    content_type=media_type,
                    digests=digests,
                    options=self.destination.options,
                )
        except FileFailed as exc:
            self._set(replace(_from_file_failure(output, exc), kept_uri=kept_uri))
            return
        self._set(
            OutputResult(
                output=output,
                status=STORED,
                content_fingerprint=digests.sha256,
                uri=written.uri,
                public_url=written.public_url,
                media_type=media_type,
                size_bytes=digests.size,
                source_sha256=source.sha256,
                method=method,
                kept_uri=kept_uri,
            )
        )

    async def _keep_original(
        self, path: Path, media_type: str, digests: Digests
    ) -> tuple[str, str]:
        """The output in the permanent store at ``key_for(sha256)``: its key and its URI.

        Our own store, so any failure here is transient (decision 5): the command
        retries after the reclaim idle, and nothing is filed without its kept copy.
        Uploaded once, resumably, under its own session file beside the destination's.
        """
        assert self.keep is not None and self.kept is not None
        name = self.kept.key_for(digests.sha256)
        try:
            written = await self.kept.writer.write_if_absent(
                name,
                path,
                content_type=media_type,
                digests=digests,
                session_file=path.with_name(f"{path.name}.kept.upload.json"),
                options={"storage_class": self.keep.storage_class},
            )
        except TransientMediaError:
            raise
        except Exception as exc:
            raise TransientMediaError(
                f"the permanent store refused a kept original: {type(exc).__name__}: {exc}"
            ) from exc
        return name, written.uri

    async def _store_analysis(self, source: Fetched) -> None:
        a = self.analysis
        seed = a.seed.lookup(source.sha256, source.size_bytes)
        if seed is not None and await adopt(
            seed,
            copier=a.copier,
            source_md5=a.source_md5,
            store_key=a.store_key,
            timeout_seconds=a.timeout_seconds,
        ):
            self._set(
                OutputResult(
                    output=ANALYSIS,
                    status=STORED,
                    content_fingerprint=seed.sha256,
                    uri=a.store.uri_for(seed.sha256),
                    media_type=ANALYSIS_MEDIA_TYPE,
                    size_bytes=seed.size,
                    source_sha256=source.sha256,
                    method="adopted",
                )
            )
            return
        out = self.workdir / "analysis.ogg"
        try:
            with self.fetcher.room(self.workdir, source.size_bytes // 4):
                await self.tools.run(analysis_argv(source.path, out))
        except ToolError as exc:
            self._set(_failed(ANALYSIS, MediaReason.MEDIA_UNREADABLE, str(exc)))
            return
        digests = await file_digests(out)
        try:
            uri = await asyncio.to_thread(
                a.store.store_file, out, digests.sha256, ANALYSIS_MEDIA_TYPE
            )
        except Exception as exc:
            raise _store_failure(exc) from exc
        self._set(
            OutputResult(
                output=ANALYSIS,
                status=STORED,
                content_fingerprint=digests.sha256,
                uri=uri,
                media_type=ANALYSIS_MEDIA_TYPE,
                size_bytes=digests.size,
                source_sha256=source.sha256,
                method="encoded",
            )
        )


def media_type_is_unkept(media_type: str) -> bool:
    """Whether co-core would name this ``.bin``: no reader of the tree expects one."""
    return extension_for_media_type(media_type) == "bin"


def _store_failure(exc: Exception) -> Exception:
    """The permanent store is this host's own: any failure there is transient."""
    return TransientMediaError(
        f"the permanent store refused the analysis copy: {type(exc).__name__}: {exc}"
    )
