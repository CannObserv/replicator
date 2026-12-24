"""The ``content.replicate`` handler and its two path guards.

Structurally the fetch handler's counterpart: the loop decides a command's fate,
this decides what the work *is* and refuses what it must. What differs is the
direction — fetch reads an arbitrary origin into temp storage, replicate writes
our own permanent stores — and every refusal here exists because that inversion
removes the bound the fetch trust model rests on
(``docs/contracts/content-replicate-issuer-contract.md``).

**This writes for ``gcs``** (#29), through ``AsyncGcsDriver.create_if_absent`` —
T4's primitive, behind every guard below — or, when the blob already sits in a
bucket, ``copy_if_absent``: the same never-overwrite rule as a server-side
``rewrite``, so the bytes never transit this host (#114 item 5). ``gdrive`` and ``ia`` have no
conditional create yet, so a command naming one is refused ``provider_disabled``,
the same path a host with no binding at all takes.

**A writer is a bucket, so the writers are keyed by alias** (CR #26). Keying them
by provider collapsed every ``gcs`` binding onto one driver and let an alias write
into a bucket it was never bound to: ``validate_destination`` guards the *prefix*
half of the T3 root, and nothing downstream re-checks the bucket, because by then
it is baked into the driver that was chosen.

**Both guards are allow-lists.** The source is resolved from a validated
fingerprint through the store's own mapping, so a path never comes from the
message; the destination must sit under the alias root. Deny-lists were the
obvious shape for both and lose the same way ``tests/test_boundaries.py``'s echo
scan lost three times: they are only ever as complete as the last probe.
"""

import asyncio
import re
import string
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import NamedTuple, Protocol
from urllib.parse import urlsplit

from co_core.effects.gcs import GcsCopyIfAbsent, GcsCreateIfAbsent, GcsCreateResult
from co_core.pure.models.changes import ContentReplicateCommand
from co_core.pure.util.blobstore import FINGERPRINT_RE, METADATA_CONTENT_SHA256, BlobStore
from co_core.pure.util.gcs import GcsCreateOutcome

from src.core.config import DEFAULT_WRITE_TIMEOUT_SECONDS
from src.core.errors import (
    PermanentReplicateError,
    ReplicateReason,
    TransientReplicateError,
    is_terminal_provider_status,
)
from src.core.logging import get_logger
from src.worker.aliases import AliasBinding, AliasTable

logger = get_logger(__name__)

# The schemes a ``blob_uri`` may carry, one per ``BlobStore`` backend: ``file://``
# from ``LocalBlobStore``, ``gs://`` from ``GcsBlobStore`` (#7; both co-core's since
# #114). A tuple rather than a check against the configured backend on purpose — this
# worker can be redeployed onto the other backend while commands naming the previous
# one are still in the PEL. Those have to parse far enough to be recognized as *a blob
# reference from the other backend*, which ``locate_blob`` then reports as expired
# rather than invalid; refusing them here on the scheme would collapse that
# distinction and tell the issuer to stop trying.
_BLOB_URI_SCHEMES = ("file", "gs")

# What a rendered destination segment may contain. Printable ASCII minus the
# separators and qualifiers the guard rejects outright — deliberately narrower
# than any provider would accept, because widening it later is additive and
# narrowing it is not.
#
# Braces are **excluded on purpose**, and they are the interesting exclusion: a
# provider would accept them, but under T3 the issuer renders, so a ``{`` here
# almost certainly means an unrendered ``{ns.field}`` got through and R1 was
# skipped. Refusing costs an exotic-but-legal key and buys the issuer a failure
# fact instead of a permanent artifact named after a template.
_ALLOWED_IN_SEGMENT = frozenset(string.ascii_letters + string.digits + "._-+=@,()[]~ ")


# How much of a message-derived value reaches the journal. One constant rather
# than a literal at each site, so the two cannot drift into disagreeing about how
# much of an untrusted string is safe to record (CR #20).
#
# **Both remaining uses are refusals, and that is the whole scope of it (#87).**
# It bounds a string that *failed* validation and is being quoted back — one of
# which also becomes a fact's ``detail``, so the bound protects the wire and not
# just the journal. (Not the DLQ entry: its ``dlq.reason`` is the loop's fixed
# token, and the message rides the dead-letter's log line.) It deliberately does
# not reach the success path: a key that has passed ``validate_destination`` and
# been accepted by the provider is no longer untrusted input, it is the name of a
# permanent artifact, and a prefix of it names nothing.
_LOGGED_VALUE_CHARS = 120


def _refuse(message: str, reason: ReplicateReason) -> PermanentReplicateError:
    """Build the refusal. Every one of these is terminal and pre-credential."""
    return PermanentReplicateError(message, reason=reason)


class LocatedBlob(NamedTuple):
    """A validated source: the fingerprint, and the store that minted its URI."""

    fingerprint: str
    store: BlobStore


def locate_blob(
    blob_uri: str,
    *,
    store: BlobStore,
    permanent: Sequence[BlobStore] = (),
    refused: Sequence[BlobStore] = (),
) -> LocatedBlob:
    """The blob ``blob_uri`` names and the store holding it, or a terminal refusal (T3a).

    **Any store this host reads may have minted it** (#114): the temp store, or a
    permanent store the host is configured with. Each is asked to derive the URI
    for the fingerprint, and only an exact match selects it, so the permanent
    store widens T3a by one bucket and not to every ``gs://`` URI. That is what
    lets Archiver publish weeks after a fetch, once the bytes are persisted,
    rather than racing the temp tier's seven days (MUST-7). A permanent URI with
    nothing behind it is ``blob_expired`` too: never persisted, or deleted by an
    operator, and a fresh fetch and persist is the remedy either way.

    **The message's path is never used.** The fingerprint is extracted, validated
    against co-core's ``FINGERPRINT_RE``, and the URI is then compared against one derived
    from the store — so the only string that reaches the filesystem is one the
    store itself built. An implementation that parsed the URI into a path would
    be a read-side traversal on a service whose destinations include public,
    undeletable archive.org items: ``file:///etc/replicator/co-pypi-reader.json``
    as a ``blob_uri`` would publish this host's GCS reader key permanently.

    Two failures, kept distinguishable because the remedies are opposite:
    ``invalid_source`` means the issuer named something this store never minted
    and re-fetching fixes nothing; ``blob_expired`` means it named the right blob
    too late, which a fresh fetch under a new ``command_id`` does fix (MUST-7
    inverted — for replicate the scheduling obligation is the issuer's).

    **``refused`` are stores this host keeps bytes in that may not be a source**
    — the captures stores, for replicate (#189). A URI one of them minted is
    ``invalid_source``, said as a capture, before anything else is asked: on a
    ``local`` host with no permanent store, ``gs://`` is a scheme no source mints,
    and the backend-flip branch below would answer ``blob_expired`` — telling the
    issuer to re-fetch something no fetch makes publishable.
    """
    fingerprint = fingerprint_in(blob_uri)
    if fingerprint is not None and any(r.uri_for(fingerprint) == blob_uri for r in refused):
        raise _refuse(
            "blob_uri names a capture; captures are not replicated (archiver#411)",
            ReplicateReason.INVALID_SOURCE,
        )
    stores = (store, *permanent)
    # Each store's URI for this fingerprint, temp first. At most one can match:
    # a URI names a bucket (or a root) and a prefix, and no two stores share both.
    minted: list[str] = []
    source = None
    if fingerprint is not None:
        minted = [candidate.uri_for(fingerprint) for candidate in stores]
        source = next((c for c, uri in zip(stores, minted, strict=True) if uri == blob_uri), None)
    if fingerprint is None or source is None:
        if fingerprint is not None and _names_another_backend(blob_uri, minted):
            # The one exception to the paragraph below, and it is about #7's flip
            # rather than about issuers. A worker restarted onto the other
            # backend still has commands in its PEL naming the previous one;
            # those blobs are genuinely unreachable, but a fresh fetch does
            # produce them. Reporting `invalid_source` there tells the issuer the
            # opposite — and Archiver, the replicate issuer, has no fetch path of
            # its own to disregard the advice with, so the occasion is lost
            # permanently (archiver#175).
            #
            # Narrow on purpose: the value still has to be well-formed for a
            # backend we know and still has to end in a valid fingerprint. No
            # byte is read on either branch.
            raise _refuse(
                "blob_uri names a blob from a storage backend this worker no longer reads",
                ReplicateReason.BLOB_EXPIRED,
            )
        # One branch for "not a fingerprint" and "not our URI" on purpose: both
        # mean the same thing to an issuer — this is not a reference we handed
        # out — and splitting them would invite a caller to treat the second as
        # recoverable. `detail` carries the value for the journal; it is bounded
        # because an unbounded message value should not reach a log line whole.
        raise _refuse(
            "blob_uri is not a reference any store here minted: "
            f"{blob_uri[:_LOGGED_VALUE_CHARS]!r}",
            ReplicateReason.INVALID_SOURCE,
        )
    if not source.exists(fingerprint):
        raise _refuse("the blob for this command is no longer stored", ReplicateReason.BLOB_EXPIRED)
    return LocatedBlob(fingerprint, source)


def _names_another_backend(blob_uri: str, minted: Sequence[str]) -> bool:
    """Whether ``blob_uri``'s scheme is one no store here mints.

    Against every store this host reads, not only the temp one (#114): once a
    permanent store is configured, ``gs://`` is a scheme this host reads even
    beside a local temp store, so a stranger bucket there is not ours rather
    than "the other backend".

    Answered by comparing schemes rather than by asking the store what it is:
    ``BlobStore`` is a ``Protocol`` describing what a store *does*, and a
    ``backend`` member added for one caller's benefit would be the first thing on
    it that is about identity instead. The scheme is already the observable
    difference, and it is one ``uri_for`` hands over for free.

    Neither guard the first cut carried survived: this is reached only where
    ``fingerprint_in`` already returned a fingerprint, which means ``blob_uri``
    parsed and ``minted`` exists. A ``None`` check and a ``ValueError`` catch for
    states the caller has already excluded are lines nothing can execute, and
    coverage said so.
    """
    return urlsplit(blob_uri).scheme not in {urlsplit(uri).scheme for uri in minted}


def fingerprint_in(blob_uri: str) -> str | None:
    """The fingerprint a blob URI ends with, if it is one at all.

    Scheme-checked here rather than by the caller because the backend decides
    what a valid ``blob_uri`` looks like, and co-core leaves the scheme "the
    consumer's business" precisely so this stays one decision in one place. #7
    grew the branch this was written for: ``gs://`` joined ``file://``, and the
    comparison against ``store.uri_for`` above did not change at all — which is
    the payoff for never having parsed the value into a path.

    **The scheme list is a filter, not the check.** Both spellings reach the same
    two lines, and neither is trusted: a ``file://`` URI put to a store backed by
    a bucket fails the ``uri_for`` comparison exactly as a stranger's bucket
    does. What this function decides is only whether the string ends in something
    shaped like a fingerprint — the store decides whether that fingerprint is
    one it minted.

    The pattern is co-core's ``FINGERPRINT_RE`` rather than a second spelling of
    it (#114): the store validates every call against that same rule, so this
    guard and the store cannot disagree about what a fingerprint is. The *method*
    matters as much as the rule: the store calls ``fullmatch``, and this called
    ``.match`` until #243, which let one trailing newline through. Lower-case
    only, because the store derives paths from the exact string — accepting
    upper-case would make two spellings of one fingerprint address two different
    files on a case-sensitive filesystem.

    The extraction is deliberately identical for both. A bucket key has no
    directory semantics, so ``..`` in one means nothing and is refused by the
    comparison rather than by a normalization step that would have to be correct
    for two different path grammars.
    """
    try:
        parts = urlsplit(blob_uri)
    except ValueError:
        return None
    if parts.scheme not in _BLOB_URI_SCHEMES or not parts.path:
        return None
    stem = parts.path.rsplit("/", 1)[-1].removesuffix(".bin")
    # ``fullmatch``, the store's own call. The pattern ended in ``$`` before co-core
    # 0.53.3, where ``.match`` admitted a final ``\n``. ``fullmatch`` refuses it
    # whichever way the pattern is anchored (#243).
    return stem if FINGERPRINT_RE.fullmatch(stem) else None


def validate_destination(destination: str, *, binding: AliasBinding) -> str:
    """The alias-rooted key for a rendered destination, or a terminal refusal (T3).

    Returns the joined key rather than a bare "ok" so there is exactly one place
    the root is applied — a caller that validated here and joined elsewhere could
    write outside a root it had just checked.

    **Refused, never repaired.** Same argument as refusing an unsendable header
    rather than stripping it, and sharper here: under T4 the rendered path *is*
    the idempotency key, so a silently-normalized destination would make a
    redelivery target a different key and defeat the no-op that stops a
    redelivery from destroying an artifact.

    **Any ``%`` is refused, not decoded** (CR #16, #22). The first cut decoded and
    then checked, which is the obvious way to catch ``%2e%2e`` — and it silently
    *repaired* a mid-path ``%2F`` into a separator, so ``a/b%2Fc.pdf`` landed at
    ``a/b/c.pdf``. That breaks the "refused, never repaired" rule this function is
    built on, using the very decode the traversal check needed. Under T3 the
    issuer renders, so a rendered path has no business carrying escapes at all;
    refusing them makes the traversal question moot rather than answering it, and
    "how many rounds do we decode" stops being a question anyone needs an opinion
    about.

    The test is on the character, not on ``unquote``: ``unquote`` only rewrites
    well-formed ``%XX``, so ``%zz`` and a trailing ``%`` pass through it
    unchanged and would have been refused by the segment allow-list instead —
    the right outcome reached by a rule the docstring did not describe (CR #22).
    One check now owns every ``%``, and the refusal says which rule refused it.

    Checked on the rendered string, because T3 puts the render on the issuer — a
    surviving ``{ns.field}`` means the issuer skipped R1, and the brace is
    refused as an ordinary disallowed character rather than recognised as a
    placeholder, because this service never learns that vocabulary.
    """
    if "%" in destination:
        raise _refuse(
            "destination carries percent-encoding; send the rendered path",
            ReplicateReason.INVALID_DESTINATION,
        )
    why = _why_bad_destination(destination)
    if why is not None:
        raise _refuse(
            f"destination is not a usable key: {why}", ReplicateReason.INVALID_DESTINATION
        )
    return f"{binding.prefix}/{destination}" if binding.prefix else destination


def _why_bad_destination(rendered: str) -> str | None:
    """Why this rendered path cannot be written, or ``None`` if it can.

    Segment-wise rather than by string comparison against the root: a prefix check
    admits ``reps-other`` under root ``reps``, which is the containment bug this
    shape does not have.
    """
    if not rendered or not rendered.strip():
        return "it is empty"
    if rendered != rendered.strip():
        return "it has leading or trailing whitespace"
    if rendered.startswith("/"):
        return "it is absolute"
    if rendered.endswith("/"):
        return "it ends with a separator"
    if "\\" in rendered:
        return "it contains a backslash"
    if re.match(r"^[A-Za-z]:", rendered):
        return "it carries a drive qualifier"
    segments = rendered.split("/")
    for segment in segments:
        if not segment:
            return "it has an empty segment"
        if segment in (".", ".."):
            return "it has a relative segment"
        bad = {char for char in segment if char not in _ALLOWED_IN_SEGMENT}
        if bad:
            # Bounded like every other message-derived value (CR #24). This string
            # does not only reach the journal: it becomes the failure fact's
            # `detail` on the wire, so an unbounded segment would reach a place
            # the bound exists to protect. The character set is the actionable
            # part anyway.
            return (
                f"segment {segment[:_LOGGED_VALUE_CHARS]!r} has "
                f"disallowed characters {sorted(bad)[:8]!r}"
            )
    return None


# The provider-write seam. Structurally ``AsyncGcsDriver.create_if_absent``, kept
# as a Protocol so the handler is testable without a bucket and so a second
# provider satisfies it without importing anything from here.
class ConditionalWriter(Protocol):
    """Write only if absent; never overwrite. The contract's T4 primitive.

    Two shapes of it: from bytes this host holds, or bucket to bucket (#114 item 5).
    """

    async def create_if_absent(self, effect: GcsCreateIfAbsent) -> GcsCreateResult: ...

    async def copy_if_absent(self, effect: GcsCopyIfAbsent) -> GcsCreateResult: ...


# The archiver ``gcs`` sub-schema's fields, and the only keys read out of
# ``object_options``. co-core models nothing inside that dict, so an issuer may
# put anything there; forwarding it blindly would turn a typo into a provider
# error, and reading a fixed set keeps this a pass-through rather than an
# interpretation — Replicator never learns what a storage class *means*.
GCS_OPTIONS = ("cache_control", "content_disposition", "storage_class")


def gcs_object_options(object_options: object) -> dict[str, str | None]:
    """The three ``GCS_OPTIONS`` read out of an opaque ``object_options``, ``None`` if absent.

    One reading for both writers, replicate's and media's (#362): a key outside the
    three is never sent, and a dict that isn't one reads as empty.

    A value that is neither a string nor ``None`` is refused (#380), because GCS can't be
    relied on to: it answers 400 for an integer ``storage_class``, but took a list as
    ``cache_control`` and created the object. Callers read this before any storage or
    provider call. The refusal names the type and never the value, which is the issuer's.
    """
    supplied = object_options if isinstance(object_options, dict) else {}
    options: dict[str, str | None] = {}
    for name in GCS_OPTIONS:
        value = supplied.get(name)
        if value is not None and not isinstance(value, str):
            raise _refuse(
                f"object_options.{name} is not a string: {type(value).__name__}",
                ReplicateReason.INVALID_DESTINATION,
            )
        options[name] = value
    return options


# The handler seam the loop dispatches to, matching ``src.worker.handler``'s.
type ReplicateHandler = Callable[[ContentReplicateCommand], Awaitable[None]]


# The success-fact seam. It takes the command and the URL rather than a built
# event, deliberately: constructing ``ReplicationCompleteEvent`` means naming the
# three correlators, and this module is **not** on the charter's echo allowlist.
# Keeping the construction in ``replicate_reporter`` — which is — leaves the
# handler unable to name a domain field even by accident, which is the property
# ``DOMAIN_ECHO_MODULES`` records by leaving this file out (#29).
type CompletePublisher = Callable[[ContentReplicateCommand, str], Awaitable[None]]


def build_replicate_handler(
    *,
    store: BlobStore,
    permanent_stores: Sequence[BlobStore] = (),
    refused_stores: Sequence[BlobStore] = (),
    aliases: AliasTable,
    writers: Mapping[str, ConditionalWriter],
    complete: CompletePublisher,
    write_timeout_seconds: int = DEFAULT_WRITE_TIMEOUT_SECONDS,
) -> ReplicateHandler:
    """Wire the replicate byte path: guards, then T4's conditional create.

    Order is the contract's and is load-bearing: the alias resolves first, then
    the provider is checked, then the alias's own writer, then the destination,
    then its ``object_options`` (#380), then the source. Every one of those is
    decided against host config or the message alone, so a refused command is
    refused **before any credential is touched** — the guarantee T1 offers the
    issuer, and it holds only if nothing reorders these.

    ``destination_conflict`` is the one refusal that cannot join them: learning
    that a destination holds *differing* bytes takes an authenticated read, which
    is why it is decided from the write's own outcome rather than up here.

    ``writers`` is keyed **by alias, not by provider** (CR #26). A driver holds
    exactly one bucket for its lifetime, so the key has to be whatever selects a
    bucket — keyed by provider, two ``gcs`` bindings collapsed onto one driver and
    a command could land outside the root its own binding declared. An alias with
    no writer is refused, which is what ``gdrive`` and ``ia`` get today and what a
    binding whose driver failed to build at startup gets too.

    ``complete`` publishes the success fact: the handler owns it the way the byte
    path owns ``blob_available``, because the loop's seam sees failures only.

    ``permanent_stores`` are the other stores a ``blob_uri`` may name (#114); the
    bytes are read from whichever one minted it. ``refused_stores`` are the
    captures stores (#189): a ``blob_uri`` they minted is ``invalid_source``.
    """

    async def handle(command: ContentReplicateCommand) -> None:
        # The consume path is serial, so this window is also how long the group
        # goes without reading — a queued command ages for exactly as long as the
        # one before it takes (#96, CannObserv/broker#20). Started before the
        # guards rather than around the write: a refusal is fast, but only the
        # whole handler is the number the loop is held for.
        started = time.monotonic()
        binding = aliases.resolve(command.credentials_alias)
        if binding is None:
            # The alias name is a *key* here and nowhere else — never logged as a
            # value, never branched on beyond "did it resolve". The charter's
            # replicate invariant asserts that mechanically.
            raise _refuse(
                "the alias named by this command is not provisioned on this host",
                ReplicateReason.ALIAS_UNKNOWN,
            )
        if command.provider != binding.provider:
            raise _refuse(
                f"the alias is bound to {binding.provider!r}, not {command.provider!r}",
                ReplicateReason.PROVIDER_DISABLED,
            )
        # The same string that resolved the binding, looked up in a second table
        # keyed identically (CR #39). Taking it from ``binding.alias`` instead
        # looked more host-derived and was not — it made one key derivable two
        # ways, so a table built outside ``load_alias_table`` could disable a
        # binding whose driver had built fine. The alias is still only ever a
        # *key*: two lookups, no branch on its value.
        writer = writers.get(command.credentials_alias)
        if writer is None:
            raise _refuse(
                f"no {command.provider!r} writer is enabled on this host",
                ReplicateReason.PROVIDER_DISABLED,
            )
        key = validate_destination(command.destination, binding=binding)
        options = gcs_object_options(command.object_options)
        # Located, not read: the guard answers "is this ours, still here" without
        # touching the bytes (CR #15). The stream below is the read, and it is
        # handed straight to the driver rather than materialized here.
        # Off the loop thread: the guard's ``exists`` check is a ``stat`` on the
        # local backend and a network round trip on the object store (#7). Same
        # rule as the byte path — ``tests/worker/test_storage_offloop.py``.
        try:
            source = await asyncio.to_thread(
                locate_blob,
                command.blob_uri,
                store=store,
                permanent=permanent_stores,
                refused=refused_stores,
            )
        except (PermanentReplicateError, ValueError, TypeError, AttributeError, LookupError):
            # A refusal is already classified; the rest are defects on this side
            # of the seam, left to the delivery ceiling like ``_write``'s
            # ``ValueError`` (CR 7) — classified transient, they retried forever.
            raise
        except Exception as exc:
            # The existence check is a network call on the object store — and on
            # the permanent store for every late publication (#114) — so it fails
            # the way the read in ``_write`` does, and is classified the same way.
            # Unclassified, a 503 burned the delivery ceiling into a terminal
            # ``handler_error`` for an issuer that cannot re-fetch (archiver#175).
            raise _classify_source_failure(exc) from exc

        # A blob already in a bucket is copied there, server-side, rather than
        # downloaded and uploaded again (#114 item 5).
        bucket_source = _bucket_object(source.store, source.fingerprint)
        result = await _write(
            writer,
            command,
            key=key,
            fingerprint=source.fingerprint,
            store=source.store,
            bucket_source=bucket_source,
            options=options,
            timeout_seconds=write_timeout_seconds,
        )
        if result.outcome is GcsCreateOutcome.CONFLICT:
            raise _refuse(
                f"the destination already holds different bytes: {result.detail}",
                ReplicateReason.DESTINATION_CONFLICT,
            )
        if result.outcome is GcsCreateOutcome.INDETERMINATE:
            # The contract's T4 table has three rows and this outcome is a
            # fourth: a 412 whose confirming read found *no object* is a race,
            # not a conflict — the object can be deleted between the two calls,
            # and an unfinalized resumable upload is invisible as an object, so
            # they are indistinguishable from here. Closing it terminally would
            # tell an issuer no artifact is coming, about a destination that is
            # empty and would take the very next attempt.
            #
            # Transient means the entry stays pending and **nothing is
            # published** (CR #28) — there is no non-terminal fact on this wire;
            # ``build_replicate_reporter`` stamps ``terminal=True`` on every fact
            # it emits. The issuer learns when the retry resolves the race, and
            # MUST-6's reaper is the backstop if it never does.
            raise TransientReplicateError(
                f"the conditional create could not be resolved: {result.detail}"
            )

        # Written (or already identical) — publish *after* the object exists, the
        # same ordering the byte path uses: a fact pointing at an artifact that is
        # not there is unrepairable by the consumer, while an object with no fact
        # repairs itself on the redelivery T4 makes safe.
        #
        # ``result.public_url`` and not anything off the command (#36): it is
        # present only where there was a successful write or a confirming read
        # that found the object.
        #
        # Checked rather than assumed, because the seam permits what the wire
        # refuses: ``GcsCreateResult`` types the field ``str | None`` and
        # ``ConditionalWriter`` is a Protocol any provider may satisfy, while
        # ``ReplicationCompleteEvent.public_url`` is a required ``str``. Unchecked,
        # a success carrying no URL raised a ValidationError inside the publisher,
        # which re-raises — so the command stayed pending and retried forever
        # against a driver that would answer the same way every time.
        #
        # Raised **unclassified**, like the driver's own ValueError (CR #27):
        # this is a defect on our side of the seam, retrying cannot fix it, and
        # the delivery ceiling is what turns it into a `handler_error` fact
        # rather than silence.
        if result.public_url is None:
            raise ValueError(
                f"the provider reported {result.outcome.value} with no public_url; "
                "a success fact cannot be published without one"
            )
        await complete(command, result.public_url)
        logger.info(
            "replicated a blob",
            extra={
                "command_id": command.command_id,
                "provider": command.provider,
                "outcome": result.outcome.value,
                # How the bytes got there (#114 item 5): a server-side `copy` from
                # a bucket, or an `upload` from this host. The runbook's phase C
                # reads it to confirm the copy is live.
                "method": "upload" if bucket_source is None else "copy",
                # The key below names an object only together with its bucket: a
                # cutover that keeps rendered keys and moves the bucket repeats the
                # key (archiver#283). The host's binding, never the alias, which
                # is a key and not a value (charter 2b).
                "bucket": binding.bucket,
                # In full, deliberately (#87). This is the only place the journal
                # records what was written as a *key*, and a truncated one is
                # worse than useless: it cannot be pasted into `gcloud storage`,
                # and two artifacts written into one folder in the same second
                # log identically. Unbounded is safe here in a way it is not at
                # the refusal sites — the segment allow-list has already rejected
                # every control character, and the provider accepted the key,
                # which for GCS caps it at 1024 bytes. **That ceiling is GCS's,
                # not this module's**: `ConditionalWriter` is a Protocol so a
                # second provider can satisfy it, and nothing here bounds a key's
                # length. Re-ask this question when one lands, rather than
                # assuming every provider brings a limit.
                "key": key,
                # The whole handler: the guards, the source download, the
                # provider write and the fact, which together are how long the
                # group went without reading.
                #
                # **Not the same window as the fetch line's field of this name**,
                # and the two are easy to read as one series (CR 1). That one is
                # ``FetchResult.duration_ms`` — the origin round trip alone, with
                # the pacing wait on its own ``paced_seconds`` and the store
                # write counted nowhere. So fetch's number understates its
                # handler and this one does not, which matters precisely where
                # both get quoted: sizing somebody's threshold against how long
                # this consumer holds a group (#96, CannObserv/broker#20).
                #
                # Journal-only, and journal-only on purpose — adding it to the
                # wire would be a contract edit, and the question it answers is
                # an operator's.
                "duration_ms": round((time.monotonic() - started) * 1000, 1),
            },
        )

    return handle


async def _write(
    writer: ConditionalWriter,
    command: ContentReplicateCommand,
    *,
    key: str,
    fingerprint: str,
    store: BlobStore,
    bucket_source: tuple[str, str] | None,
    options: Mapping[str, str | None],
    timeout_seconds: int,
) -> GcsCreateResult:
    """Hand the blob to the provider, classifying whatever comes back.

    ``bucket_source`` — the source's bucket and key — selects the server-side copy
    (#114 item 5); ``None``, a filesystem store, keeps the upload below.

    The stream is closed on every path — a leaked handle per failed command is a
    slow descriptor exhaustion, and the failing paths are the ones that repeat.

    ``ValueError`` is deliberately **excluded from the classification below**:
    it is the driver's own guard against a non-seekable or text-mode stream,
    which is a bug on this side of the seam rather than a provider condition, so
    it is re-raised untouched and reaches ``_handle_unclassified`` where the
    delivery ceiling can see it (CR #27, #44).
    """
    # The object's content address (#114 item 4): its key is the issuer's, so
    # nothing else on it leads back to the blob. Rides the write itself — no
    # `update` grant — and is not back-filled on a 412, so it marks objects
    # written since.
    stamp = {METADATA_CONTENT_SHA256: fingerprint}

    if bucket_source is not None:
        return await _copy(
            writer,
            command,
            key=key,
            source=bucket_source,
            metadata=stamp,
            options=options,
            timeout_seconds=timeout_seconds,
        )

    try:
        # The heaviest ``BlobStore`` call there is, and therefore the one that
        # least belongs on the loop: on the object store this downloads the
        # entire blob before the handle is usable (#7).
        data = await asyncio.to_thread(store.open_stream, fingerprint)
    except FileNotFoundError as exc:
        # The retention sweep runs concurrently with this loop, so the window
        # between ``locate_blob``'s existence check and this open is real
        # (CR #33). Uncaught, it closed the command as ``handler_error`` after
        # burning the ceiling — losing the one reason whose remedy the issuer
        # owns, which is to fetch again under a new command_id.
        #
        # One catch for both backends because the *store* translates: the object
        # backend raises this rather than the SDK's ``NotFound`` (CR #3), which
        # keeps ``google.api_core`` out of a provider-agnostic module and keeps
        # this from growing a catch per backend. Under the object store the
        # window is *wider* rather than narrower — lifecycle deletion is
        # asynchronous and owes us no notice.
        raise _refuse(
            "the blob for this command was swept before it could be read",
            ReplicateReason.BLOB_EXPIRED,
        ) from exc
    except OSError as exc:
        # A disk that is full, read-only or gone: this host's problem, not the
        # command's, and a different host may well succeed.
        raise TransientReplicateError(f"the blob could not be opened: {exc}") from exc
    except Exception as exc:
        # The object-store backend's failures, classified the same way the write
        # path classifies the same provider's (CR #3). Unclassified, a 503 while
        # reading the blob became a `handler_error` fact with the delivery
        # ceiling burnt — a terminal answer to a command that a retry would have
        # completed, for the one issuer that cannot re-fetch (archiver#175).
        raise _classify_source_failure(exc) from exc

    with data:
        try:
            return await writer.create_if_absent(
                GcsCreateIfAbsent(
                    blob_name=key,
                    data=data,
                    # **As** the command says, never inferred from the
                    # destination's extension — the reason co-core made this
                    # field required.
                    content_type=command.media_type,
                    timeout_seconds=timeout_seconds,
                    metadata=stamp,
                    **options,
                )
            )
        except ValueError:
            raise
        except Exception as exc:
            raise _classify_provider_failure(exc) from exc


async def _copy(
    writer: ConditionalWriter,
    command: ContentReplicateCommand,
    *,
    key: str,
    source: tuple[str, str],
    metadata: Mapping[str, str],
    options: Mapping[str, str | None],
    timeout_seconds: int,
) -> GcsCreateResult:
    """The bucket-to-bucket write: a ``rewrite`` under ``ifGenerationMatch=0`` (#114 item 5).

    T4 unchanged: create-if-absent, and a 412 resolved from the two objects'
    *reported* md5s, which co-core compares — so the outcomes are the upload's.
    It runs as the alias's writer, which therefore needs ``get`` on the source
    bucket as well as ``create`` on its own; without it the copy is a 403 and
    closes ``provider_disabled``, like any other missing grant.

    A missing source is ``FileNotFoundError`` from co-core and only then, so it
    maps to ``blob_expired`` exactly as a failed read does in ``_write``.
    """
    source_bucket, source_key = source
    try:
        return await writer.copy_if_absent(
            GcsCopyIfAbsent(
                source_bucket=source_bucket,
                source_blob_name=source_key,
                blob_name=key,
                # Required on the copy too, and **as** the command says: a body
                # naming a property also keeps the temp tier's `customTime` off
                # the destination (co-core's docstring).
                content_type=command.media_type,
                timeout_seconds=timeout_seconds,
                metadata=metadata,
                **options,
            )
        )
    except FileNotFoundError as exc:
        raise _refuse(
            "the blob for this command was swept before it could be copied",
            ReplicateReason.BLOB_EXPIRED,
        ) from exc
    except ValueError:
        raise
    except Exception as exc:
        raise _classify_provider_failure(exc) from exc


def _bucket_object(store: BlobStore, fingerprint: str) -> tuple[str, str] | None:
    """The bucket and key ``store`` keeps these bytes under, or ``None`` off an object store.

    Parsed from ``store.uri_for`` — a URI the store *minted*, not the message's
    ``blob_uri`` — so this is not the parse T3a forbids: the only string read is
    one this host built from a validated fingerprint.
    """
    parts = urlsplit(store.uri_for(fingerprint))
    if parts.scheme != "gs":
        return None
    return parts.netloc, parts.path.lstrip("/")


def _classify_source_failure(exc: Exception) -> Exception:
    """A failure reaching the blob in whichever store holds it (CR #3).

    Two callers: the read in ``_write``, and the handler's existence check through
    ``locate_blob`` (CR 1) — either store, temp or permanent (#114).

    **Only the transient half is claimed**, matching the byte path's
    ``in_store``. 5xx, 408/429 and anything with no status stay open — the retry
    is free and T4 makes it safe. A terminal status is re-raised unclassified,
    which is today's path: the delivery ceiling, then ``handler_error``. The
    accurate alternative would be a new ``ReplicateReason`` for "this worker
    cannot read its own temp store", and the existing tokens all describe the
    *destination* — ``provider_disabled`` on a source failure would tell an
    issuer its destination is unavailable, which is worse than a generic answer.
    A new token is a contract edit, not a review fix.
    """
    if is_terminal_provider_status(exc):
        return exc
    return TransientReplicateError(
        f"the blob could not be read from storage: {type(exc).__name__}: {exc}"
    )


def _classify_provider_failure(exc: Exception) -> Exception:
    """Does this provider failure close the command, or leave it open (CR #27)?

    Everything used to be transient, which is exempt from the delivery ceiling —
    so a 403 on a misprovisioned bucket retried forever and **published no fact
    at all**, leaving the issuer waiting on a command that could never succeed.
    It was reachable from the wire, too: ``object_options`` is an opaque dict, so
    a bad ``storage_class`` is a 400 any bus writer could use to park a command
    in the PEL indefinitely.

    The rule is the HTTP status, read off the exception rather than matched
    against a class:

    - **4xx, except 408 and 429** — the same command will fail the same way on
      every retry, so it closes. A 400 is the issuer's (its rendered key or its
      ``object_options``), which is ``invalid_destination``; the rest are the
      host's — no such bucket, no permission to create — and their remedy is an
      operator act, which is what ``provider_disabled`` already means.
    - **anything else** — 5xx, the two retryable 4xx, and every failure with no
      status at all (a socket dying mid-upload) — stays open. T4 makes retrying
      the write safe, which is what lets this default be the generous one.

    The status is read as a number rather than caught as
    ``google.api_core.exceptions.*``; the reasoning moved to
    ``is_terminal_provider_status`` when the storage path became a second caller
    (CR #3).
    """
    status = getattr(exc, "code", None)
    if not is_terminal_provider_status(exc):
        return TransientReplicateError(f"the provider write failed: {type(exc).__name__}: {exc}")
    reason = (
        ReplicateReason.INVALID_DESTINATION if status == 400 else ReplicateReason.PROVIDER_DISABLED
    )
    return _refuse(f"the provider refused the write ({status}): {exc}", reason)
