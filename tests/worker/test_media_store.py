"""Media storage (#362): the chunked create-if-absent upload, the seed index, adoption."""

import asyncio
import base64
import hashlib
import json

import pytest
from co_core.effects.gcs import GcsCopyIfAbsent, GcsCreateOutcome, GcsCreateResult

from src.core.errors import MediaReason, TransientMediaError
from src.worker.media_fetch import FileFailed
from src.worker.media_store import (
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
        self.public_url = f"https://storage.googleapis.com/{bucket.name}/{name}"

    def create_resumable_upload_session(self, **kwargs):
        self.bucket.sessions.append((self.name, kwargs, dict(self.metadata or {})))
        if self.bucket.session_error is not None:
            raise self.bucket.session_error
        return "https://upload.example/session-1"


class Existing:
    def __init__(self, md5, size):
        self.md5_hash = md5
        self.size = size


class FakeBucket:
    def __init__(self, name="co-gcs-media", existing=None):
        self.name = name
        self.existing = existing or {}
        self.sessions = []
        self.session_error = None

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
