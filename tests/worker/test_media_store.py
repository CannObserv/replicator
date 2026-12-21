"""Media storage (#362): the chunked create-if-absent upload, the seed index, adoption."""

import asyncio
import base64
import hashlib
import json
import logging
import stat

import pytest
from co_core.effects.gcs import GcsCopyIfAbsent, GcsCreateOutcome, GcsCreateResult

from src.core.errors import MediaReason, TransientMediaError
from src.worker.media_fetch import FileFailed
from src.worker.media_store import (
    REWRITE_CALL_TIMEOUT_SECONDS,
    ChunkedWriter,
    SeedEntry,
    SeedIndex,
    adopt,
    file_digests,
)

CHUNK = 256 * 1024


class Response:
    def __init__(self, status, headers=None, body=None):
        self.status_code = status
        self.headers = headers or {}
        self._body = body or {}

    def json(self):
        return self._body


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name
        self.metadata = None
        self.md5_hash = None
        self.cache_control = None
        self.content_disposition = None
        self.storage_class = None
        self.public_url = f"https://storage.googleapis.com/{bucket.name}/{name}"

    def create_resumable_upload_session(self, **kwargs):
        self.bucket.sessions.append((self.name, kwargs, dict(self.metadata or {})))
        self.bucket.options.append(
            {k: getattr(self, k) for k in ("cache_control", "content_disposition", "storage_class")}
        )
        if self.bucket.session_error is not None:
            raise self.bucket.session_error
        return self.bucket.session_uri


class Existing:
    def __init__(self, md5, size):
        self.md5_hash = md5
        self.size = size


class FakeBucket:
    def __init__(self, name="co-gcs-media", existing=None):
        self.name = name
        self.existing = existing or {}
        self.sessions = []
        self.options = []
        self.session_error = None
        self.session_uri = "https://upload.example/session-1"

    def get_blob(self, name, timeout=None):
        return self.existing.get(name)

    def blob(self, name):
        return FakeBlob(self, name)


class FakePut:
    """GCS's resumable protocol: 308 until the last chunk, then 200 with the object."""

    def __init__(self, md5, *, fail_first=0, final_status=200):
        self.md5 = md5
        self.calls = []
        self.fail_first = fail_first
        self.final_status = final_status
        self.received = 0

    def __call__(self, url, *, headers, data, timeout):
        self.calls.append(headers["Content-Range"])
        if self.fail_first:
            self.fail_first -= 1
            return Response(503)
        if data is None:  # a status query
            return Response(308, {"Range": f"bytes=0-{self.received - 1}"} if self.received else {})
        _, span = headers["Content-Range"].split(" ")
        rng, total = span.split("/")
        end = int(rng.split("-")[1])
        self.received = end + 1
        if self.received < int(total):
            return Response(308, {"Range": f"bytes=0-{end}"})
        return Response(self.final_status, body={"md5Hash": self.md5})


def _file(tmp_path, size):
    path = tmp_path / "f.bin"
    path.write_bytes(bytes(i % 251 for i in range(size)))
    return path


def _writer(bucket, put, *, stop=None):
    return ChunkedWriter(
        bucket,
        chunk_bytes=CHUNK,
        timeout_seconds=5,
        stop=stop or asyncio.Event(),
        put=put,
        retry_delays=(0.0, 0.0),
    )


async def test_file_digests_are_sha256_and_base64_md5(tmp_path):
    path = _file(tmp_path, 1000)
    data = path.read_bytes()

    digests = await file_digests(path)

    assert digests.sha256 == hashlib.sha256(data).hexdigest()
    assert digests.md5_b64 == base64.b64encode(hashlib.md5(data).digest()).decode()
    assert digests.size == 1000


async def test_a_file_goes_up_in_chunks_under_if_generation_match_zero(tmp_path):
    path = _file(tmp_path, CHUNK * 2 + 10)
    digests = await file_digests(path)
    bucket = FakeBucket()
    put = FakePut(digests.md5_b64)

    result = await _writer(bucket, put).write_if_absent(
        "a/b-" + digests.sha256 + ".mp4", path, content_type="video/mp4", digests=digests
    )

    assert result.created is True
    assert result.uri == f"gs://co-gcs-media/a/b-{digests.sha256}.mp4"
    assert result.public_url.endswith(f"a/b-{digests.sha256}.mp4")
    name, kwargs, metadata = bucket.sessions[0]
    assert kwargs["if_generation_match"] == 0
    assert kwargs["content_type"] == "video/mp4"
    assert kwargs["size"] == CHUNK * 2 + 10
    assert metadata == {"co-content-sha256": digests.sha256}
    assert len(put.calls) == 3


async def test_the_destinations_object_options_ride_the_session(tmp_path):
    """The RepSpec's class and headers reach the object, as replicate's do (#362)."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()

    await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
        "k",
        path,
        content_type="x/y",
        digests=digests,
        options={
            "storage_class": "NEARLINE",
            "cache_control": "public, max-age=60",
            "content_disposition": None,
        },
    )

    assert bucket.options == [
        {
            "cache_control": "public, max-age=60",
            "content_disposition": None,
            "storage_class": "NEARLINE",
        }
    ]


async def test_the_writer_sets_only_the_three_named_options(tmp_path):
    """CR 2: a mapping its one caller did not filter still sets nothing else on the blob."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()
    set_on_blob = []
    real_blob = bucket.blob

    def blob(name):
        made = real_blob(name)
        made.__dict__["acl"] = "untouched"
        set_on_blob.append(made)
        return made

    bucket.blob = blob

    await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
        "k", path, content_type="x/y", digests=digests, options={"acl": "publicRead"}
    )

    assert set_on_blob[0].acl == "untouched"


async def test_no_object_options_leave_the_bucket_default(tmp_path):
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()

    await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
        "k", path, content_type="x/y", digests=digests
    )

    assert bucket.options == [
        {"cache_control": None, "content_disposition": None, "storage_class": None}
    ]


async def test_identical_bytes_already_there_write_nothing(tmp_path):
    """A redelivery, or a refresh that fetched the same bytes."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket(existing={"k": Existing(digests.md5_b64, 100)})
    put = FakePut(digests.md5_b64)

    result = await _writer(bucket, put).write_if_absent(
        "k", path, content_type="audio/mpeg", digests=digests
    )

    assert result.created is False
    assert bucket.sessions == [] and put.calls == []


async def test_different_bytes_at_the_key_are_a_write_conflict(tmp_path):
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket(existing={"k": Existing("bm90LXRoZS1zYW1l", 100)})

    with pytest.raises(FileFailed) as caught:
        await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
            "k", path, content_type="audio/mpeg", digests=digests
        )

    assert caught.value.reason == MediaReason.WRITE_CONFLICT


async def test_a_chunk_that_fails_is_resumed_from_what_gcs_holds(tmp_path):
    path = _file(tmp_path, CHUNK * 2)
    digests = await file_digests(path)
    put = FakePut(digests.md5_b64, fail_first=1)

    result = await _writer(FakeBucket(), put).write_if_absent(
        "k", path, content_type="x/y", digests=digests
    )

    assert result.created is True
    assert "*/" in put.calls[1]  # the status query after the failure


async def test_a_chunk_that_keeps_failing_is_transient(tmp_path):
    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)

    with pytest.raises(TransientMediaError):
        await _writer(FakeBucket(), FakePut(digests.md5_b64, fail_first=99)).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )


async def test_a_stop_between_chunks_abandons_the_upload(tmp_path):
    """Nothing is finalized, so no partial object is ever visible (#362 correction 7)."""
    path = _file(tmp_path, CHUNK * 3)
    digests = await file_digests(path)
    stop = asyncio.Event()

    class StopAfterOne(FakePut):
        def __call__(self, url, **kwargs):
            stop.set()
            return super().__call__(url, **kwargs)

    put = StopAfterOne(digests.md5_b64)
    with pytest.raises(TransientMediaError, match="stopping"):
        await _writer(FakeBucket(), put, stop=stop).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )

    assert len(put.calls) == 1


async def test_a_finalized_object_with_another_md5_is_refused(tmp_path):
    path = _file(tmp_path, 100)
    digests = await file_digests(path)

    with pytest.raises(TransientMediaError, match="md5"):
        await _writer(FakeBucket(), FakePut("d3Jvbmc=")).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )


@pytest.mark.parametrize(
    ("status", "reason"),
    [(403, MediaReason.PROVIDER_DISABLED), (400, MediaReason.INVALID_DESTINATION)],
)
async def test_a_refused_session_closes_the_output(tmp_path, status, reason):
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()

    class Refused(Exception):
        code = status

    bucket.session_error = Refused("no")

    with pytest.raises(FileFailed) as caught:
        await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )

    assert caught.value.reason == reason


# A session that outlives a stop (#371, Finding 5).


def _session_file(path):
    return path.with_name(f"{path.name}.upload.json")


async def _stopped_after_one_chunk(tmp_path, bucket, put, path, digests, session_file):
    stop = asyncio.Event()

    class StopAfterOne:
        def __call__(self, url, **kwargs):
            stop.set()
            return put(url, **kwargs)

    with pytest.raises(TransientMediaError, match="stopping"):
        await _writer(bucket, StopAfterOne(), stop=stop).write_if_absent(
            "k", path, content_type="x/y", digests=digests, session_file=session_file
        )


async def test_a_stopped_upload_keeps_its_session_and_the_next_delivery_resumes_it(tmp_path):
    path = _file(tmp_path, CHUNK * 3)
    digests = await file_digests(path)
    bucket = FakeBucket()
    put = FakePut(digests.md5_b64)  # GCS: it remembers what it received
    session_file = _session_file(path)
    await _stopped_after_one_chunk(tmp_path, bucket, put, path, digests, session_file)

    kept = json.loads(session_file.read_text())
    assert stat.S_IMODE(session_file.stat().st_mode) == 0o600
    assert kept == {
        "name": "k",
        "md5": digests.md5_b64,
        "size": CHUNK * 3,
        "session": "https://upload.example/session-1",
    }

    put.calls.clear()
    result = await _writer(bucket, put).write_if_absent(
        "k", path, content_type="x/y", digests=digests, session_file=session_file
    )

    assert result.created is True
    assert len(bucket.sessions) == 1  # no second session
    assert put.calls[0] == f"bytes */{CHUNK * 3}"  # asked where to resume
    assert put.calls[1].startswith(f"bytes {CHUNK}-")  # and sent only the rest
    assert not session_file.exists()


@pytest.mark.parametrize(
    "field", [{"name": "other"}, {"md5": "b3RoZXI="}, {"size": 1}], ids=["key", "md5", "size"]
)
async def test_a_kept_session_for_other_bytes_is_never_resumed(tmp_path, field):
    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)
    session_file = _session_file(path)
    session_file.write_text(
        json.dumps(
            {
                "name": "k",
                "md5": digests.md5_b64,
                "size": CHUNK,
                "session": "https://upload.example/old",
                **field,
            }
        )
    )
    bucket = FakeBucket()
    put = FakePut(digests.md5_b64)

    await _writer(bucket, put).write_if_absent(
        "k", path, content_type="x/y", digests=digests, session_file=session_file
    )

    assert len(bucket.sessions) == 1
    assert "*/" not in put.calls[0]


async def test_a_kept_session_gcs_has_lost_starts_a_new_one(tmp_path):
    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)
    session_file = _session_file(path)
    session_file.write_text(
        json.dumps({"name": "k", "md5": digests.md5_b64, "size": CHUNK, "session": "https://gone"})
    )
    bucket = FakeBucket()
    inner = FakePut(digests.md5_b64)

    def put(url, **kwargs):
        if url == "https://gone":
            return Response(404)
        return inner(url, **kwargs)

    result = await _writer(bucket, put).write_if_absent(
        "k", path, content_type="x/y", digests=digests, session_file=session_file
    )

    assert result.created is True
    assert len(bucket.sessions) == 1
    assert not session_file.exists()


async def test_a_kept_session_gcs_already_finalized_is_done(tmp_path):
    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)
    session_file = _session_file(path)
    session_file.write_text(
        json.dumps({"name": "k", "md5": digests.md5_b64, "size": CHUNK, "session": "https://s"})
    )
    bucket = FakeBucket()

    def put(url, *, headers, data, timeout):
        assert data is None, "a finalized session gets only a status query"
        return Response(200, body={"md5Hash": digests.md5_b64})

    result = await _writer(bucket, put).write_if_absent(
        "k", path, content_type="x/y", digests=digests, session_file=session_file
    )

    assert result.created is True
    assert bucket.sessions == []
    assert not session_file.exists()


async def test_a_session_that_fails_the_output_is_deleted(tmp_path):
    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)
    session_file = _session_file(path)

    with pytest.raises(FileFailed):
        await _writer(FakeBucket(), lambda url, **kw: Response(403)).write_if_absent(
            "k", path, content_type="x/y", digests=digests, session_file=session_file
        )

    assert not session_file.exists()


async def test_the_session_uri_never_reaches_the_journal(tmp_path, caplog):
    """A session URI authorizes the upload without further auth (GCS docs)."""
    import requests  # noqa: PLC0415

    path = _file(tmp_path, CHUNK)
    digests = await file_digests(path)
    bucket = FakeBucket()
    bucket.session_uri = (
        "https://storage.googleapis.com/upload?uploadType=resumable&upload_id=SECRET"
    )
    inner = FakePut(digests.md5_b64)
    failed = []

    def put(url, **kwargs):
        if not failed:
            failed.append(1)
            raise requests.ConnectionError(
                f"HTTPSConnectionPool(host='storage.googleapis.com', port=443): Max retries "
                f"exceeded with url: {url.removeprefix('https://storage.googleapis.com')}"
            )
        return inner(url, **kwargs)

    with caplog.at_level(logging.DEBUG):
        await _writer(bucket, put).write_if_absent(
            "k", path, content_type="x/y", digests=digests, session_file=_session_file(path)
        )

    (error,) = [r.error for r in caplog.records if hasattr(r, "error")]
    assert "SECRET" not in error
    assert "upload_id=<redacted>" in error  # the line is still there, redacted


# The seed index.

ENTRY = {
    "raw_bytes": 4321,
    "analysis_key": "staging/gate-b/acquired/yt-abc/analysis.opus",
    "analysis_sha256": "b" * 64,
    "analysis_md5": "bWQ1",
    "analysis_bytes": 999,
    "pair": "yt-abc",
}


def _index(tmp_path, entries=None, **top):
    path = tmp_path / "seed.json"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "recipe": "analysis-audio/1",
                "bucket": "co-gcs-example-permanent",
                "entries": entries or {"a" * 64: ENTRY},
                **top,
            }
        )
    )
    return path


def test_the_seed_index_finds_a_source_by_digest_and_size(tmp_path):
    index = SeedIndex.load(_index(tmp_path))

    entry = index.lookup("a" * 64, 4321)

    assert entry == SeedEntry(
        bucket="co-gcs-example-permanent",
        key=ENTRY["analysis_key"],
        sha256="b" * 64,
        md5_b64="bWQ1",
        size=999,
    )


def test_a_source_of_another_size_is_no_match(tmp_path):
    """The byte check compares sha256 and size_bytes both (#362 §8)."""
    assert SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4320) is None


def test_no_index_adopts_nothing(tmp_path):
    assert SeedIndex.load(None).lookup("a" * 64, 4321) is None


def test_an_index_for_another_recipe_is_refused(tmp_path):
    with pytest.raises(ValueError, match="recipe"):
        SeedIndex.load(_index(tmp_path, recipe="analysis-audio/2"))


def test_an_entry_with_a_bad_digest_is_dropped(tmp_path):
    index = SeedIndex.load(
        _index(tmp_path, entries={"a" * 64: {**ENTRY, "analysis_sha256": "nope"}})
    )

    assert index.lookup("a" * 64, 4321) is None


# Adoption.


class FakeCopier:
    def __init__(self, outcome=GcsCreateOutcome.WROTE, md5="bWQ1"):
        self.outcome = outcome
        self.md5 = md5
        self.effects = []

    async def copy_if_absent(self, effect: GcsCopyIfAbsent) -> GcsCreateResult:
        self.effects.append(effect)
        return GcsCreateResult(
            outcome=self.outcome, blob_name=effect.blob_name, public_url="u", remote_md5=self.md5
        )


class FakeSource:
    def __init__(self, md5):
        self.md5 = md5

    async def __call__(self, bucket, key):
        return self.md5


async def test_a_verified_cached_copy_is_copied_to_its_content_address(tmp_path):
    entry = SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4321)
    copier = FakeCopier()

    adopted = await adopt(
        entry,
        copier=copier,
        source_md5=FakeSource("bWQ1"),
        store_key=lambda d: f"blobs/{d}.bin",
        timeout_seconds=30,
    )

    assert adopted is True
    effect = copier.effects[0]
    assert effect.source_bucket == "co-gcs-example-permanent"
    assert effect.source_blob_name == ENTRY["analysis_key"]
    assert effect.blob_name == f"blobs/{'b' * 64}.bin"
    assert effect.content_type == "audio/ogg"


async def test_a_cached_copy_that_changed_since_the_import_is_not_adopted(tmp_path):
    entry = SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4321)
    copier = FakeCopier()

    adopted = await adopt(
        entry,
        copier=copier,
        source_md5=FakeSource("Y2hhbmdlZA=="),
        store_key=lambda d: d,
        timeout_seconds=30,
    )

    assert adopted is False
    assert copier.effects == []


async def test_a_conflicting_copy_is_not_adopted(tmp_path):
    entry = SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4321)

    adopted = await adopt(
        entry,
        copier=FakeCopier(GcsCreateOutcome.CONFLICT),
        source_md5=FakeSource("bWQ1"),
        store_key=lambda d: d,
        timeout_seconds=30,
    )

    assert adopted is False


async def test_a_missing_cached_copy_is_not_adopted(tmp_path):
    entry = SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4321)

    adopted = await adopt(
        entry,
        copier=FakeCopier(),
        source_md5=FakeSource(None),
        store_key=lambda d: d,
        timeout_seconds=30,
    )

    assert adopted is False


@pytest.mark.parametrize(
    "error",
    [FileNotFoundError("the cached copy is gone"), RuntimeError("403 Forbidden"), TimeoutError()],
)
async def test_a_copy_that_raises_is_not_adopted(tmp_path, error):
    """CR 1: the spec's fallback is to encode, whatever the copy raised."""
    entry = SeedIndex.load(_index(tmp_path)).lookup("a" * 64, 4321)

    class Raising(FakeCopier):
        async def copy_if_absent(self, effect):
            raise error

    adopted = await adopt(
        entry,
        copier=Raising(),
        source_md5=FakeSource("bWQ1"),
        store_key=lambda d: d,
        timeout_seconds=30,
    )

    assert adopted is False


async def test_a_session_refused_412_compares_what_is_there(tmp_path):
    """CR 5: a competing write landed between the read and the session."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()

    class PreconditionFailed(Exception):
        code = 412

    def session(**kwargs):
        bucket.existing["k"] = Existing(digests.md5_b64, 100)
        raise PreconditionFailed("conditionNotMet")

    bucket.blob = lambda name: type(
        "B",
        (),
        {
            "metadata": None,
            "md5_hash": None,
            "create_resumable_upload_session": staticmethod(session),
            "public_url": f"https://storage.googleapis.com/co-gcs-media/{name}",
        },
    )()

    result = await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
        "k", path, content_type="x/y", digests=digests
    )

    assert result.created is False


async def test_the_session_carries_the_md5_so_gcs_refuses_other_bytes(tmp_path):
    """CR 6: validated before the object exists, not after."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)
    bucket = FakeBucket()
    seen = {}
    real_blob = bucket.blob

    def blob(name):
        made = real_blob(name)
        original = made.create_resumable_upload_session

        def session(**kwargs):
            seen["md5"] = made.md5_hash
            return original(**kwargs)

        made.create_resumable_upload_session = session
        return made

    bucket.blob = blob

    await _writer(bucket, FakePut(digests.md5_b64)).write_if_absent(
        "k", path, content_type="x/y", digests=digests
    )

    assert seen["md5"] == digests.md5_b64


async def test_a_refused_finalize_is_transient(tmp_path):
    """CR 6: GCS answers 400 when the finished bytes miss the md5; the next try re-reads."""
    path = _file(tmp_path, 100)
    digests = await file_digests(path)

    with pytest.raises(TransientMediaError, match="md5"):
        await _writer(FakeBucket(), FakePut(digests.md5_b64, final_status=400)).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )


@pytest.mark.parametrize("status", [404, 410])
async def test_a_lost_session_is_transient(tmp_path, status):
    """CR 7: an expired session is restartable, never a provider refusal."""
    path = _file(tmp_path, CHUNK * 2)
    digests = await file_digests(path)

    with pytest.raises(TransientMediaError, match="session"):
        await _writer(FakeBucket(), FakePut(digests.md5_b64, final_status=status)).write_if_absent(
            "k", path, content_type="x/y", digests=digests
        )


# The stop-aware server-side copy (#388 decision 4): permanent store → destination.


class Coded(Exception):
    def __init__(self, code):
        super().__init__(f"HTTP {code}")
        self.code = code


class RewriteBlob(FakeBlob):
    """A destination blob whose ``rewrite`` answers from its bucket's script."""

    content_type = None

    def rewrite(
        self, source, *, token=None, if_generation_match=None, timeout=None, retry="client"
    ):
        bucket = self.bucket
        bucket.rewrites.append(
            {
                "source": (source.bucket.name, source.name),
                "token": token,
                "if_generation_match": if_generation_match,
                "timeout": timeout,
                "retry": retry,
                "content_type": self.content_type,
                "metadata": dict(self.metadata or {}),
                "options": {
                    k: getattr(self, k)
                    for k in ("cache_control", "content_disposition", "storage_class")
                },
            }
        )
        step = bucket.script.pop(0)
        if isinstance(step, Exception):
            raise step
        if callable(step):
            step()  # may raise; if it returns, the next step answers this call
            step = bucket.script.pop(0)
        if step is None:
            self.md5_hash = bucket.final_md5
            return None, 10, 10
        return step, 5, 10


class CopyBucket(FakeBucket):
    def __init__(self, name="co-gcs-media", existing=None, script=None, final_md5=None):
        super().__init__(name, existing)
        self.rewrites = []
        self.script = list(script or [None])
        self.final_md5 = final_md5
        self.client = CopyClient()

    def blob(self, name):
        return RewriteBlob(self, name)


class SourceBlob(FakeBlob):
    """The copy's source: there unless its bucket says otherwise."""

    def exists(self, timeout=None, retry=None):
        if isinstance(self.bucket.present, Exception):
            raise self.bucket.present
        return self.bucket.present


class SourceBucket(FakeBucket):
    def __init__(self, name, present):
        super().__init__(name)
        self.present = present

    def blob(self, name):
        return SourceBlob(self, name)


class CopyClient:
    def __init__(self):
        self.source_present = True

    def bucket(self, name):
        return SourceBucket(name, self.source_present)


async def _copy(bucket, digests, *, stop=None, options=None):
    return await _writer(bucket, FakePut(digests.md5_b64), stop=stop).copy_if_absent(
        "media/full-" + digests.sha256 + ".mp4",
        source_bucket="co-gcs-example-permanent",
        source_name="blobs/" + digests.sha256 + ".bin",
        content_type="video/mp4",
        digests=digests,
        options=options,
    )


async def test_a_copy_rewrites_token_by_token_under_if_generation_match_zero(tmp_path):
    """One rewrite call per thread call, the token carried, the bytes never local."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=["t1", "t2", None], final_md5=digests.md5_b64)

    written = await _copy(bucket, digests)

    assert [r["token"] for r in bucket.rewrites] == [None, "t1", "t2"]
    assert {r["if_generation_match"] for r in bucket.rewrites} == {0}
    assert {r["source"] for r in bucket.rewrites} == {
        ("co-gcs-example-permanent", f"blobs/{digests.sha256}.bin")
    }
    assert written.uri == f"gs://co-gcs-media/media/full-{digests.sha256}.mp4"
    assert written.created is True


async def test_each_rewrite_call_is_one_request_bounded_above_gcss_slice(tmp_path):
    """The rehearsal: GCS answers a cross-class call in ~28 s, so the blob timeout can't bound it.

    And no client retry: under ``if_generation_match`` the client retries a timeout or a
    5xx for up to 120 s inside one thread call, which a stop can't interrupt.
    """
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=["t1", None], final_md5=digests.md5_b64)

    await _copy(bucket, digests)

    assert {r["timeout"] for r in bucket.rewrites} == {REWRITE_CALL_TIMEOUT_SECONDS}
    assert REWRITE_CALL_TIMEOUT_SECONDS >= 2 * 28
    assert {r["retry"] for r in bucket.rewrites} == {None}


async def test_a_hiccup_sends_the_same_token_again(tmp_path):
    """Our retry, not the client's: the progress GCS made is kept by the token."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=["t1", Coded(503), None], final_md5=digests.md5_b64)

    written = await _copy(bucket, digests)

    assert [r["token"] for r in bucket.rewrites] == [None, "t1", "t1"]
    assert written.created is True


async def test_hiccups_past_the_retry_delays_are_transient(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(503), Coded(503), Coded(503)])

    with pytest.raises(TransientMediaError, match="kept failing"):
        await _copy(bucket, digests)

    assert len(bucket.rewrites) == 3


async def test_a_stop_during_a_hiccup_abandons_the_copy(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    stop = asyncio.Event()

    def hiccup():
        stop.set()
        raise Coded(503)

    bucket = CopyBucket(script=["t1", hiccup], final_md5=digests.md5_b64)

    with pytest.raises(TransientMediaError, match="stopping"):
        await _copy(bucket, digests, stop=stop)

    assert len(bucket.rewrites) == 2


async def test_the_copy_carries_the_type_the_stamp_and_the_destinations_options(tmp_path):
    """A non-empty body, so the source's own metadata never rides onto the destination."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(final_md5=digests.md5_b64)

    await _copy(
        bucket,
        digests,
        options={"storage_class": "STANDARD", "cache_control": "no-store", "acl": "x"},
    )

    (call,) = bucket.rewrites
    assert call["content_type"] == "video/mp4"
    assert call["metadata"] == {"co-content-sha256": digests.sha256}
    assert call["options"] == {
        "cache_control": "no-store",
        "content_disposition": None,
        "storage_class": "STANDARD",
    }


async def test_a_stop_between_rewrite_calls_abandons_the_copy(tmp_path):
    """Nothing is visible until the rewrite completes; the next delivery starts it again."""
    digests = await file_digests(_file(tmp_path, 100))
    stop = asyncio.Event()
    bucket = CopyBucket(script=[stop.set, "t1", "t2", None], final_md5=digests.md5_b64)

    with pytest.raises(TransientMediaError, match="stopping"):
        await _copy(bucket, digests, stop=stop)

    assert len(bucket.rewrites) == 1


async def test_identical_bytes_already_at_the_destination_copy_nothing(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    name = f"media/full-{digests.sha256}.mp4"
    bucket = CopyBucket(existing={name: Existing(digests.md5_b64, 100)})

    written = await _copy(bucket, digests)

    assert written.created is False
    assert bucket.rewrites == []


def _written_meanwhile(bucket, name, md5):
    """A step: the object appears at the destination, and this call answers 412."""

    def step():
        bucket.existing[name] = Existing(md5, 100)
        raise Coded(412)

    return step


async def test_a_412_with_the_same_md5_is_already_stored(tmp_path):
    """Written between the read and the rewrite, or a retried call whose answer was lost."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket()
    name = f"media/full-{digests.sha256}.mp4"
    bucket.script = [_written_meanwhile(bucket, name, digests.md5_b64)]

    written = await _copy(bucket, digests)

    assert written.created is False


async def test_a_412_with_another_md5_is_a_write_conflict(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket()
    name = f"media/full-{digests.sha256}.mp4"
    bucket.script = [_written_meanwhile(bucket, name, "b3RoZXI=")]

    with pytest.raises(FileFailed) as caught:
        await _copy(bucket, digests)

    assert caught.value.reason == MediaReason.WRITE_CONFLICT


@pytest.mark.parametrize(
    ("status", "reason"),
    [(403, MediaReason.PROVIDER_DISABLED), (400, MediaReason.INVALID_DESTINATION)],
)
async def test_a_refused_copy_closes_the_output_as_the_upload_does(tmp_path, status, reason):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(status)])

    with pytest.raises(FileFailed) as caught:
        await _copy(bucket, digests)

    assert caught.value.reason == reason


async def test_a_404_with_the_source_gone_is_transient(tmp_path):
    """Our own object gone between the write and the copy: an operator delete."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(404)])
    bucket.client.source_present = False

    with pytest.raises(TransientMediaError, match="source"):
        await _copy(bucket, digests)


async def test_a_404_with_the_source_there_closes_the_output_as_the_upload_does(tmp_path):
    """Review finding 2: the destination bucket is what's missing, which the upload's
    session 404 closes ``provider_disabled``; retrying would hold the whole fact."""
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(404)])

    with pytest.raises(FileFailed) as caught:
        await _copy(bucket, digests)

    assert caught.value.reason == MediaReason.PROVIDER_DISABLED


async def test_a_404_whose_source_cant_be_checked_is_transient(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(404)])
    bucket.client.source_present = Coded(503)

    with pytest.raises(TransientMediaError):
        await _copy(bucket, digests)


@pytest.mark.parametrize("status", [408, 429, 503])
async def test_a_provider_hiccup_is_transient(tmp_path, status):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(script=[Coded(status)] * 3)

    with pytest.raises(TransientMediaError):
        await _copy(bucket, digests)


async def test_a_copied_object_with_another_md5_is_refused(tmp_path):
    digests = await file_digests(_file(tmp_path, 100))
    bucket = CopyBucket(final_md5="b3RoZXI=")

    with pytest.raises(TransientMediaError, match="md5"):
        await _copy(bucket, digests)
