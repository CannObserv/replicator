"""Failure vocabulary for the consume path.

The loop — not the handler — decides retry vs dead-letter, but the handler is
the only thing that knows *why* it failed. These two types let it say so
directly, so classification does not rest on the loop recognizing every
exception type the byte path might raise (see the transient tuple in
``src.worker.loop``, which is the fallback for what it did not anticipate).

Since #9 the vocabulary has a second dimension. *Retry-or-not* is the exception
type; *why* is the ``reason``, which the loop copies onto the stream's failure
fact so an issuer can close a pending command with a cause instead of a timeout.
The distinction matters because three unrelated permanent conditions — a 404, an
unfetchable scheme, an oversized body — all raise one exception type, and by the
time ``process_message`` catches it the only thing separating them would be the
message string. Naming the reason at the raise site is what keeps the loop from
having to parse it back out.

**Two layers since #29.** ``TransientError`` / ``PermanentError`` are what the
loop catches, so a second command stream classifies its own failures without the
retry-or-not decision learning it exists; the ``*FetchError`` leaves are what the
byte path raises, so a raise site still says which handler is speaking.

**Three fates since #17.** Retry, dead-letter, and *complete without bytes* —
``CompletedWithoutBlobError``, which publishes a fact and acks and reaches no
DLQ: a 304, and since #390 a request to a held host. It is a sibling of the other
two rather than a leaf of either, because the hierarchy is what selects the fate:
subclassing ``PermanentError`` would put it straight back on the dead-letter path.
"""

from enum import StrEnum

# HTTP statuses that mean "come back later" rather than "this is wrong" (CR #27).
# Everything else in 4xx closes the command; everything in 5xx, and everything
# with no status at all, leaves it open.
_RETRYABLE_STATUSES = frozenset({408, 429})


def is_terminal_provider_status(exc: Exception) -> bool:
    """Whether a provider failure will fail the same way on every retry (CR #27).

    Shared by the replicate *write* path and the object-store *storage* path,
    which classify the same provider's failures into different error families —
    so the decision lives here and each caller keeps its own vocabulary. It was
    written for the write path and left there; a second caller is what makes a
    common home the right place rather than a speculative one.

    The status is read as a **number off the exception** rather than matched
    against ``google.api_core.exceptions.*``, and that is deliberate twice over:
    that package is a transitive dependency this project never declares, and both
    call sites sit behind provider-agnostic seams, so a second provider raising
    its own error type with an HTTP status is classified correctly without
    touching this function. 408 in particular has no named class in api_core at
    all.

    Anything with no status — a socket dying mid-upload — is **not** terminal.
    The generous default is what makes an unrecognized failure retry rather than
    close a command an issuer is waiting on.
    """
    status = getattr(exc, "code", None)
    return isinstance(status, int) and 400 <= status < 500 and status not in _RETRYABLE_STATUSES


class FailureReason(StrEnum):
    """Reason tokens: ``content.fetch``'s, plus the two the loop owns.

    A **wire contract** with every ``content.blobs`` consumer, not a local label:
    co-core deliberately types ``FetchFailedEvent.reason`` as a plain ``str``
    rather than a ``Literal`` so a producer adding a token cannot crash an older
    ``extra="ignore"`` consumer — which puts the whole of the compatibility
    burden on this end. Adding a member is additive and safe; renaming one
    changes what Watcher branches on.

    **Not every member belongs to fetch (#29).** ``UNSUPPORTED_SCHEMA_VERSION``
    and ``HANDLER_ERROR`` are raised by ``src.worker.loop`` rather than by the
    byte path, so they are emitted for *whatever* stream the loop is running and
    will reach ``content.artifacts`` as well once replicate lands. The rest are
    fetch's own. A second stream's refusals (``alias_unknown``,
    ``invalid_destination``, …) do **not** belong here — the vocabulary is
    producer-owned per stream, which is why ``ReportBuilder`` types ``reason`` as
    a plain ``str``.

    ``StrEnum`` so ``model_dump_json`` writes the token itself. Mirrors the
    taxonomy in ``docs/contracts/content-fetch-outcome-reference.md``; the two are
    edited together.
    """

    HTTP_STATUS = "http_status"
    """A non-2xx the origin meant, and meant as a refusal: a 4xx.

    Includes **412 Precondition Failed** — the other conditional-request status,
    and unlike a 304 it is an issuer error: a precondition that fails on a GET
    means the ``If-Match`` sent was one the origin could not satisfy. Decided
    with #17 rather than left to the first issuer using ``If-Match`` to discover.
    """

    DESTINATION_REFUSED = "destination_refused"
    """The URL resolved into a range this host will not fetch from (#89, #95).

    Loopback, RFC 1918, link-local, ULA, or the tailnet's CGNAT range. Terminal:
    a private destination is private again on the next reclaim, and the issuer
    hears the refusal rather than watching the command retry to the ceiling.

    **Checked per redirect hop, not only on the submitted URL**, so a 2xx issuer
    can still see this token for a public URL that redirected somewhere it may
    not follow — the ``detail`` names the address and the range, which is the
    only way the issuer can tell the two cases apart.
    """

    CREDENTIAL_UNKNOWN = "credential_unknown"
    """A ``credential_headers`` reference this host has no usable binding for (#216).

    Never provisioned, dropped at load, or off the ``fetch-<role>`` rule. Terminal,
    pre-flight: nothing was sent. The remedy is to provision the binding on the
    host, or fix the reference in the issuer's policy. ``detail`` names the header
    and the reference, never a value.
    """

    CREDENTIAL_REFUSED = "credential_refused"
    """The binding exists, but this use of it is outside it (#216).

    A hop whose host isn't in every binding's ``hosts``, that isn't ``https``, or
    isn't on port 443; or a header name that isn't the binding's. ``destination_refused``'s
    shape: pre-flight on the submitted URL, or **at the redirect hop**, before that
    hop is sent, so the value never leaves the binding's scope (C2, C3). Out of scope
    *and* in a refused range gives this token (operator call 5). An origin's 401 or
    403 when a credential was sent stays ``http_status``.
    """

    NOT_MODIFIED = "not_modified"
    """A conditional GET that succeeded: 304, and the issuer's bytes still stand.

    **Not a failure**, and the honest cost of putting it on ``fetch_failed`` (#17,
    shape A). The event's real meaning is "this command will not produce a blob";
    ``terminal`` is the field that matters, and a consumer branching on it first —
    as the contract has always required — handles this token before it has heard
    of it. A dedicated ``content_unchanged`` fact would have cost every consumer a
    dispatch arm for an outcome structurally identical to the others here.

    The consequence, which belongs next to the token rather than only in a
    docstring: wherever conditional GET is in use this dominates the stream, so
    ``fetch_failed`` volume stops being a failure signal. ``fetch_failed where
    reason != "not_modified"`` is the one to count.
    """

    ORIGIN_REFUSED = "origin_refused"
    """The host is held, so nothing was sent (#390).

    Media holds an origin that refused it (#362, #384), until an operator clears the hold
    or, after a 429 or 503, for a set time ``detail`` gives (#446). Terminal because of
    that: parked, the command could wait for ever. Media's
    token, since the event and the remedy are the same. No ``status_code``: this
    command got no answer. Closed with **no DLQ entry**, as a 304 is: the hold is what
    an operator acts on, and it was logged when it was set.
    """

    NOT_FETCHABLE = "not_fetchable"
    """Bad scheme or invalid URL — not a URL, and it will not become one."""

    TOO_LARGE = "too_large"
    """Body over ``REPLICATOR_MAX_BLOB_BYTES``."""

    INVALID_REQUEST_OPTIONS = "invalid_request_options"
    """The command's request options are not sendable (#11; ``render`` #63, ``wait`` #285).

    Refused before any request, with one exception: a selector the browser itself
    rejects is only found after the navigation (#285, operator call 11A).

    One token for both fields deliberately: the issuer's remedy is identical
    either way — fix the command and re-issue it under a fresh ``command_id`` —
    and ``detail`` carries which guard refused it for the journal.
    """

    WAIT_TIMEOUT = "wait_timeout"
    """A ``render="browser"`` fetch's ``wait`` condition was unmet at the bound (#285).

    capture's token, on fetch since cannobserv#820. **Nothing is stored**: the page as
    it stood can't be told from one that met its condition, and on a page that
    renders after ``load`` it is a false change. Terminal, as on capture: a retry is
    a whole render on the serial path. Only the condition: an unmet ``load`` stays
    unclassified and closes ``handler_error`` (#63's operator call 4).
    """

    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    """The command decoded, but at a ``schema_version`` this worker does not know."""

    HANDLER_ERROR = "handler_error"
    """Unclassified, and it exhausted the delivery ceiling."""

    # Deliberately absent: ``wrong_payload_type``. co-core's FetchFailedEvent
    # docstring listed it until cannobserv#277 struck it, because Replicator
    # cannot emit it correctly (CR #1). A frame that decoded to a non-command
    # payload carries, at most, somebody else's command_id — BlobAvailableEvent's
    # names a command that *succeeded*, which is why a blob exists for it.
    # Announcing a terminal failure against that id would tell an issuer its good
    # bytes are never coming: a wrong correlation, applied silently, which is the
    # one failure shape the contract spends three MUSTs preventing. The frame
    # dead-letters and stays silent.


class ReplicateReason(StrEnum):
    """The ``reason`` token on a ``replication_failed`` fact (#29).

    Separate from ``FailureReason`` because the vocabulary is **producer-owned
    per stream**, which is why ``ReportBuilder`` types ``reason`` as a plain
    ``str``: merging the two would give every fetch consumer a set of tokens it
    can never see and every replicate consumer the same, and the first token
    needed by only one of them would reopen the question anyway.

    The two the *loop* owns — ``unsupported_schema_version`` and
    ``handler_error`` — stay on ``FailureReason`` and are emitted for whichever
    stream is running, so they reach ``content.artifacts`` too. Only the
    handler's own refusals live here.

    Normative source: ``docs/contracts/content-replicate-issuer-contract.md``,
    "What Replicator refuses". co-core registers these in
    ``ReplicationFailedEvent``'s docstring; the two are edited together, and
    ``invalid_source`` is the one still awaiting its row there
    (cannobserv#330).
    """

    ALIAS_UNKNOWN = "alias_unknown"
    """The ``credentials_alias`` is not provisioned on this host (T2)."""

    PROVIDER_DISABLED = "provider_disabled"
    """The ``provider`` is not enabled here (T5).

    Separate from ``ALIAS_UNKNOWN`` because the remedies differ: fix the spec
    versus act on the host.
    """

    INVALID_DESTINATION = "invalid_destination"
    """The rendered ``destination`` escapes the alias root, or ``object_options``
    names a container the alias does not allow (T3) or holds a ``gcs`` option that
    is neither a string nor ``null`` (#380).

    One token for every guard, ``INVALID_REQUEST_OPTIONS``' reasoning: the
    issuer's remedy is identical either way, and ``detail`` names which refused.
    """

    INVALID_SOURCE = "invalid_source"
    """``blob_uri`` is not a reference this store minted (T3a).

    Not ``BLOB_EXPIRED``: the bytes were never named, so re-fetching fixes
    nothing. Not ``INVALID_DESTINATION``: the fault is in the issuer's plumbing,
    not the RepSpec.
    """

    BLOB_EXPIRED = "blob_expired"
    """The blob is gone. Terminal — the remedy is the issuer's (MUST-7 inverted).

    Replicator has no URL on a replicate command, and issuing a fetch for itself
    would make the consumer an issuer.
    """

    DESTINATION_CONFLICT = "destination_conflict"
    """The destination already holds **different** bytes (T4).

    The one refusal that is *not* pre-credential: learning that a destination
    holds differing bytes takes an authenticated read.
    """


class PersistReason(StrEnum):
    """The ``reason`` token on a ``persist_failed`` fact (#114 step 6).

    Its own enum for ``ReplicateReason``'s reason: the vocabulary is
    producer-owned per stream. The loop's two (``unsupported_schema_version``,
    ``handler_error``) stay on ``FailureReason`` and reach ``content.artifacts``
    for this stream too.

    Normative source: ``docs/contracts/content-persist-issuer-contract.md``. The
    first two are fixed by co-core's contract shape (cannobserv#493,
    ``PersistFailedEvent``); the other two are Replicator's.
    """

    INVALID_SOURCE = "invalid_source"
    """``blob_uri`` is not a reference this host's stores minted, or it names a
    different digest from ``content_fingerprint`` (T3a). Re-fetching fixes nothing."""

    BLOB_EXPIRED = "blob_expired"
    """The bytes left the temp tier before the persist ran. The remedy is the
    issuer's: a fresh fetch, then a persist of what it returns (MUST-7)."""

    SOURCE_CORRUPT = "source_corrupt"
    """The stored bytes do not hash to their own fingerprint, so the permanent store
    refused them (co-core's ``FingerprintMismatch``, cannobserv#492). The remedy is a
    fresh fetch, as for ``blob_expired``; separate because it is a storage fault on
    this side worth an operator's look, not a timing one on the issuer's."""

    STORE_REFUSED = "store_refused"
    """The permanent store refused the write with a terminal status (403, 404):
    the host cannot write there, and the remedy is an operator act. The persist
    counterpart of replicate's ``provider_disabled``."""


class CaptureReason(StrEnum):
    """The ``reason`` token on a ``capture_failed`` fact (#138).

    Its own enum for ``PersistReason``'s reason; the loop's two stay on
    ``FailureReason``. Fetch's spelling wherever the remedy is fetch's, so an
    issuer handling both reads one token one way.

    Normative source: ``docs/contracts/content-capture-issuer-contract.md``.
    ``invalid_request_options``, ``wait_timeout`` and ``destination_refused`` are
    fixed by co-core's ``CaptureFailedEvent``; the rest are Replicator's.
    """

    INVALID_REQUEST_OPTIONS = "invalid_request_options"
    """The viewport, the wait or its bound is unusable, or the selector is not CSS."""

    NOT_FETCHABLE = "not_fetchable"
    """The URL is not ``http(s)``, or names no host the browser could ask for."""

    DESTINATION_REFUSED = "destination_refused"
    """The URL, a redirect hop, or **any** request the page made, was refused."""

    HTTP_STATUS = "http_status"
    """The navigation's final response was a terminal non-2xx; ``status_code`` says which."""

    WAIT_TIMEOUT = "wait_timeout"
    """``load``, or the condition, was not reached within the operator's bound.
    Terminal: an unmet condition is usually the page's, and a retry is a whole render."""

    TOO_LARGE = "too_large"
    """The image is taller or wider than a capture may be, or over the blob ceiling."""

    ORIGIN_REFUSED = "origin_refused"
    """The host is held, so nothing was rendered (#390). As fetch's, no DLQ entry included."""


class MediaReason(StrEnum):
    """The ``reason`` token on ``media_failed``, or on one output of either fact (#362).

    Normative source: ``docs/contracts/content-media-issuer-contract.md``. The first
    nine are fixed by co-core's media shape (#861); the rest are Replicator's. Fetch's
    spelling wherever the remedy is fetch's, as capture's are.
    """

    INVALID_REQUEST_OPTIONS = "invalid_request_options"
    """An unknown or repeated output, or a destination that does not match the outputs."""

    UNSUPPORTED_SOURCE = "unsupported_source"
    """No enabled extractor serves the URL."""

    ALIAS_UNKNOWN = "alias_unknown"
    """The destination's alias, or the source's, is not provisioned on this host."""

    PROVIDER_DISABLED = "provider_disabled"
    """The destination's provider is not one this host writes, or its writer did not build."""

    INVALID_DESTINATION = "invalid_destination"
    """A stem is not a usable key under the alias's root, or an ``object_options`` value
    is neither a string nor ``null`` (#380)."""

    MEDIA_TOO_LARGE = "media_too_large"
    """A file an output needs is over ``REPLICATOR_MEDIA_MAX_BYTES``."""

    ORIGIN_REFUSED = "origin_refused"
    """The origin refused the host (a 429, 503, API 403, YouTube challenge), or it is held."""

    SOURCE_IS_AUDIO = "source_is_audio"
    """``not_applicable``: an audio item has no separate track."""

    NO_RENDITION = "no_rendition"
    """``not_applicable``: the platform publishes no separate audio download."""

    NOT_FETCHABLE = "not_fetchable"
    """The URL is not ``http(s)`` with a host."""

    DESTINATION_REFUSED = "destination_refused"
    """The URL, a redirect hop, or a connection a tool opened, reached a refused address."""

    HTTP_STATUS = "http_status"
    """A download answered a terminal non-2xx; ``status_code`` says which."""

    EXTRACTOR_FAILED = "extractor_failed"
    """yt-dlp or the Invintus lookup could not name the media to fetch."""

    MEDIA_UNREADABLE = "media_unreadable"
    """ffprobe or ffmpeg rejected the bytes, or the stream an output needs is absent."""

    DEADLINE_EXCEEDED = "deadline_exceeded"
    """``REPLICATOR_MEDIA_MAX_SECONDS`` passed before the output was stored."""

    WRITE_CONFLICT = "write_conflict"
    """Different bytes already sit at the output's content-addressed key."""


class HandlerError(RuntimeError):
    """Base for failures a command handler reports deliberately."""


class TransientError(HandlerError):
    """The work may succeed later: leave the message unacked for redelivery.

    Exempt from the delivery ceiling — a long-but-genuine outage must never
    silently drop a valid command.

    Carries no ``reason``: a transient failure closes nothing, and Replicator
    emits no non-terminal fact today (#9 §3, deferred — the cost is that a 429
    retrying at the reclaim cadence stays invisible for as long as it retries).
    """


class PermanentError(HandlerError):
    """The work will never succeed for this command: dead-letter it now.

    Retrying a deterministically bad command only burns the ceiling and delays
    the operator seeing it in ``<topic>.dlq``.

    ``reason`` is required. It is what the failure fact reports, and a default
    would quietly relabel a specific failure as a generic one on the wire — the
    sort of drift no test notices and every consumer inherits. ``status_code``
    is set only where there was one (``HTTP_STATUS``); a command stream whose
    failure fact models no status leaves it ``None``, which is why the loop
    passes it through rather than requiring it.

    ``reason`` is typed ``str`` **here** because the token vocabulary is
    producer-owned per stream (CR #5): replicate refuses with ``alias_unknown``
    and friends, which are deliberately not ``FailureReason`` members. The
    per-stream leaves narrow it back — see ``PermanentFetchError`` — so a raise
    site still gets its own vocabulary checked rather than accepting any string.
    """

    def __init__(self, message: str, *, reason: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.reason = reason
        self.status_code = status_code


class CompletedWithoutBlobError(HandlerError):
    """The command is finished and there are no bytes: publish, ack, no DLQ (#17).

    The third fate, and a **sibling** of the two above rather than a leaf of
    either. Descended from ``PermanentError`` it would be swallowed by
    ``process_message``'s existing arm and dead-letter exactly as before; the
    alternative — leaving it a ``PermanentFetchError`` and branching on
    ``exc.reason is FailureReason.NOT_MODIFIED`` in that arm — would make a
    **wire token load-bearing for local control flow**, so renaming a string
    Watcher branches on would silently change retry and DLQ behaviour. The fate
    is structural, exactly as the other two are.

    Named in the loop's vocabulary rather than HTTP's: the token is the issuer's
    word, the exception type is the loop's.

    Two conditions raise it: a 304, and a request to a held host (#390). The second is
    a failure, and shares the fate rather than the good news: the command is settled,
    nothing was fetched, and a dead-letter entry would tell an operator nothing the
    hold hasn't. It serves fetch and capture alike, because ``reason`` is a ``str``.

    ``reason`` is required and typed ``str`` for ``PermanentError``'s reasons: a
    default would relabel a specific outcome as a generic one on the wire, and
    the token vocabulary is producer-owned per stream. ``status_code`` is set
    where there was one.
    """

    def __init__(self, message: str, *, reason: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.reason = reason
        self.status_code = status_code


# The per-stream leaves. The loop catches the **bases** above, so a second
# command stream reports failure in its own vocabulary without the retry-or-not
# decision learning that it exists (#29). Kept as distinct types rather than
# collapsed into the bases because the raise sites are what a reader greps for:
# ``PermanentFetchError`` in the byte path says which handler is speaking.
class TransientFetchError(TransientError):
    """A ``content.fetch`` handler's transient failure."""


class TransientReplicateError(TransientError):
    """A ``content.replicate`` handler's transient failure.

    A provider 5xx or a broker hiccup: still retrying, and still silent, which is
    why the replicate contract keeps MUST-6's reaper obligation verbatim.
    """


class PermanentReplicateError(PermanentError):
    """A ``content.replicate`` handler's permanent failure.

    Narrows ``reason`` to ``ReplicateReason`` for the reason
    ``PermanentFetchError`` narrows it to ``FailureReason``: the base stays
    permissive so each stream carries its own tokens, and the leaf is where a
    raise site gets its own vocabulary checked.

    No ``status_code`` in the signature: ``ReplicationFailedEvent`` models none,
    because no documented refusal reports a provider's HTTP status as its own
    outcome — ``destination_conflict`` consumes the 412 rather than reporting it.
    A provider's status belongs in ``detail`` until a consumer branches on it.
    """

    def __init__(self, message: str, *, reason: ReplicateReason) -> None:
        super().__init__(message, reason=reason)


class TransientPersistError(TransientError):
    """A ``content.persist`` handler's transient failure: a store 5xx, a timeout."""


class PermanentPersistError(PermanentError):
    """A ``content.persist`` handler's permanent failure, narrowed to ``PersistReason``.

    No ``status_code``: ``PersistFailedEvent`` models none.
    """

    def __init__(self, message: str, *, reason: PersistReason) -> None:
        super().__init__(message, reason=reason)


class PermanentFetchError(PermanentError):
    """A ``content.fetch`` handler's permanent failure.

    Narrows ``reason`` back to ``FailureReason``. The base is permissive so a
    second stream can carry its own tokens; this leaf is where fetch's raise
    sites get the enum checked, so a typo'd token is still a type error rather
    than a string that reaches the wire (CR #5).
    """

    def __init__(
        self, message: str, *, reason: FailureReason, status_code: int | None = None
    ) -> None:
        super().__init__(message, reason=reason, status_code=status_code)


class TransientCaptureError(TransientError):
    """A ``content.capture`` handler's transient failure: a 5xx, no response, a park."""


class PermanentCaptureError(PermanentError):
    """A ``content.capture`` handler's permanent failure, narrowed to ``CaptureReason``.

    ``status_code`` is the navigation's, for ``http_status``.
    """

    def __init__(
        self, message: str, *, reason: CaptureReason, status_code: int | None = None
    ) -> None:
        super().__init__(message, reason=reason, status_code=status_code)


class TransientMediaError(TransientError):
    """A ``content.media`` handler's transient failure: a 5xx, no response, a full disk."""


class PermanentMediaError(PermanentError):
    """A ``content.media`` handler's permanent failure, narrowed to ``MediaReason``.

    Raised before any output is tried: a refusal of the command, or a source that names
    nothing to fetch. Once outputs are tried, the handler publishes the fact itself.
    """

    def __init__(
        self, message: str, *, reason: MediaReason, status_code: int | None = None
    ) -> None:
        super().__init__(message, reason=reason, status_code=status_code)
