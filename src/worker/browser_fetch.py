"""The browser fetcher: a ``render="browser"`` command's ``Fetcher`` (#63).

A second implementation of ``handler.Fetcher`` over the renderer's ``load``. Its job is a
``FetchResult`` the rest of the byte path cannot tell from the HTTP driver's: the
pacer's escalation, the status classifier, the size ceiling, fingerprint, store and
``blob_available`` all run unchanged. Design: ``docs/plans/2026-11-05-browser-fetch-design.md``.

**The result describes the stored document, not the origin's response.** The bytes are
the DOM at the load event, or once the command's ``wait`` is met (#285), re-serialized
as UTF-8, so:

- ``content-type`` is ``document.contentType`` with ``charset=utf-8``. The origin's
  charset, and its ``<meta>`` (which the serialization keeps), may say otherwise;
- there is never an ``etag`` or ``last-modified``. They describe bytes that were not
  stored, and validators are refused under ``browser`` (cannobserv#602 decision 3);
- ``retry-after`` rides along on a non-2xx, for the pacer.

**This module raises the fetch vocabulary itself**, as ``capture._render`` does for
capture: ``_fetch``'s httpx arms never see a browser failure (#173's note). What it does
not classify is unclassified on purpose (operator call 4): an unmet ``load`` or a dead
browser rides the delivery ceiling to ``handler_error``, rather than re-spending a whole
render on the serial fetch path every reclaim, forever. An unmet **wait condition** is
classified, ``wait_timeout`` (#285): its stage, not its class, tells it from ``load``.
"""

import time

from co_core.effects.fetch import FetchContent, FetchResult

from src.core.errors import FailureReason, PermanentFetchError, TransientFetchError
from src.worker.browser import (
    DestinationRefusedError,
    DocumentLoader,
    DocumentTooLargeError,
    InvalidSelectorError,
    LoadRequest,
    NavigationFailedError,
    NavigationImpossibleError,
    NotADocumentError,
    Wait,
    WaitTimeoutError,
    check_browsable,
)

FETCHER_USED = "browser"
# What the over-bound refusal calls the bound (#285): capture's says "capture ceiling".
WAIT_BOUND = "browser fetch's wait bound"


def stage_bound(timeout: float | None, default: float) -> float:
    """What bounds each stage: ``commit``, ``load`` and the condition (#63, #285).

    The issuer's ``timeout_seconds`` when it sent one, else
    ``REPLICATOR_CAPTURE_MAX_WAIT_SECONDS``. The handler checks a ``delay`` against
    the same number the load then waits under, so the two can't drift.
    """
    return default if timeout is None else timeout


class BrowserFetcher:
    """``Fetcher`` over a :class:`~src.worker.browser.DocumentLoader`."""

    def __init__(
        self,
        loader: DocumentLoader,
        *,
        default_wait_seconds: float,
        max_bytes: int,
        wait: Wait | None = None,
    ):
        self._loader = loader
        self._default_wait = default_wait_seconds
        self._max_bytes = max_bytes
        self._wait = wait

    def waiting(self, wait: Wait | None) -> "BrowserFetcher":
        """This fetcher, bound to one command's validated ``wait`` (#285).

        ``FetchContent`` has no ``wait``, and ``Fetcher`` is the HTTP driver's
        protocol too, so the handler binds the condition here rather than teaching
        the shared seam about one implementation (design decision 10).
        """
        return BrowserFetcher(
            self._loader,
            default_wait_seconds=self._default_wait,
            max_bytes=self._max_bytes,
            wait=wait,
        )

    async def execute(self, effect: FetchContent) -> FetchResult:
        """Load ``effect.url``. ``effect.headers`` holds at most ``user-agent`` here.

        The handler refused anything else before this was called, so the one header
        becomes the browser's user agent, on every request the page makes.
        ``effect.timeout``, the issuer's per-operation bound, bounds ``commit``,
        ``load`` and the bound wait condition each; the handler's deadline still
        bounds the whole.
        """
        request = LoadRequest(
            url=effect.url,
            user_agent=(effect.headers or {}).get("user-agent"),
            max_wait_seconds=stage_bound(effect.timeout, self._default_wait),
            max_bytes=self._max_bytes,
            wait=self._wait,
        )
        started = time.monotonic()
        try:
            # Before anything launches (CR 1); the renderer checks again at the seam.
            check_browsable(effect.url)
            loaded = await self._loader.load(request)
        except DestinationRefusedError as exc:
            # The guard's own refusal, reason and message intact: the URL, a redirect
            # hop, or any request the page made.
            raise exc.refusal from exc
        except NavigationFailedError as exc:
            raise TransientFetchError(f"{effect.url} failed to load: {exc}") from exc
        except (NavigationImpossibleError, NotADocumentError) as exc:
            raise PermanentFetchError(
                f"{effect.url} is not fetchable with render='browser': {exc}",
                reason=FailureReason.NOT_FETCHABLE,
            ) from exc
        except DocumentTooLargeError as exc:
            raise PermanentFetchError(
                f"{effect.url}: {exc}", reason=FailureReason.TOO_LARGE
            ) from exc
        except WaitTimeoutError as exc:
            if exc.stage == "load":
                raise  # unclassified, as before #285: the asymmetry is decision 4's
            raise PermanentFetchError(
                f"{effect.url}: {exc}; nothing stored", reason=FailureReason.WAIT_TIMEOUT
            ) from exc
        except InvalidSelectorError as exc:
            # After the navigation, the one such refusal (operator call 11A).
            raise PermanentFetchError(
                f"the wait's selector is not one the browser accepts: {exc}",
                reason=FailureReason.INVALID_REQUEST_OPTIONS,
            ) from exc
        headers: dict[str, str] = {}
        if loaded.media_type is not None:
            headers["content-type"] = f"{loaded.media_type}; charset=utf-8"
        if loaded.retry_after is not None:
            headers["retry-after"] = loaded.retry_after
        return FetchResult(
            content=loaded.document,
            status_code=loaded.status,
            headers=headers,
            # Includes any wait for the render lock: the journal's number is how long
            # this command held the serial path, which is what an operator reads it for.
            duration_ms=round((time.monotonic() - started) * 1000),
            fetcher_used=FETCHER_USED,
            final_url=loaded.final_url,
        )
