"""CR 18: GCS itself refuses to finalize bytes that miss the session's md5 (CR 6).

The unit tests prove the md5 is in the session's metadata; only the real service can
prove it is checked there, before the object exists rather than after. The temp test
bucket, because it grants delete: unique bytes per run, every object deleted in the
``finally`` and asserted gone.
"""

import asyncio
import base64
import hashlib
import uuid

import pytest
from google.cloud import storage

from src.core.errors import MediaReason, TransientMediaError
from src.worker.media_fetch import FileFailed
from src.worker.media_store import ChunkedWriter, Digests, file_digests

pytestmark = pytest.mark.gcs

# Two chunks, so the refusal comes on the finalize and not on a lone request.
CHUNK = 256 * 1024


async def test_gcs_refuses_bytes_that_miss_the_sessions_md5(gcs_blob_bucket, tmp_path):
    data = uuid.uuid4().bytes * (CHUNK // 16 + 1)
    path = tmp_path / "media.bin"
    path.write_bytes(data)
    true = await file_digests(path)
    wrong = Digests(
        sha256=true.sha256,
        md5_b64=base64.b64encode(hashlib.md5(b"other bytes").digest()).decode("ascii"),
        size=true.size,
    )
    bucket = storage.Client().bucket(gcs_blob_bucket)
    writer = ChunkedWriter(
        bucket, chunk_bytes=CHUNK, timeout_seconds=60, stop=asyncio.Event(), retry_delays=()
    )
    refused, control = f"cr18/{uuid.uuid4().hex}.bin", f"cr18/{uuid.uuid4().hex}.bin"
    try:
        with pytest.raises(TransientMediaError, match="refused to finalize"):
            await writer.write_if_absent(
                refused, path, content_type="application/octet-stream", digests=wrong
            )
        assert bucket.get_blob(refused) is None

        # The control: the same bytes and the true md5 finalize, so the refusal was the md5's.
        written = await writer.write_if_absent(
            control, path, content_type="application/octet-stream", digests=true
        )
        assert written.created
        assert bucket.get_blob(control).md5_hash == true.md5_b64
    finally:
        for name in (refused, control):
            if (blob := bucket.get_blob(name)) is not None:
                blob.delete()
        assert bucket.get_blob(refused) is None and bucket.get_blob(control) is None


async def test_the_destinations_object_options_reach_the_object(gcs_blob_bucket, tmp_path):
    """#362: the RepSpec's class and headers ride the resumable session onto the object.

    NEARLINE, because the bucket's default class would prove nothing; the object is
    small, so its early-deletion charge is negligible.
    """
    path = tmp_path / "media.bin"
    path.write_bytes(uuid.uuid4().bytes * 64)
    digests = await file_digests(path)
    bucket = storage.Client().bucket(gcs_blob_bucket)
    writer = ChunkedWriter(
        bucket, chunk_bytes=CHUNK, timeout_seconds=60, stop=asyncio.Event(), retry_delays=()
    )
    name = f"media-options/{uuid.uuid4().hex}.bin"
    try:
        await writer.write_if_absent(
            name,
            path,
            content_type="application/octet-stream",
            digests=digests,
            options={
                "storage_class": "NEARLINE",
                "cache_control": "public, max-age=60",
                "content_disposition": 'attachment; filename="media.bin"',
            },
        )
        stored = bucket.get_blob(name)
        assert stored.storage_class == "NEARLINE"
        assert stored.cache_control == "public, max-age=60"
        assert stored.content_disposition == 'attachment; filename="media.bin"'
    finally:
        if (blob := bucket.get_blob(name)) is not None:
            blob.delete()
        assert bucket.get_blob(name) is None


async def test_a_refused_object_option_closes_the_output_at_the_session(gcs_blob_bucket, tmp_path):
    """CR 1: GCS refuses a bad class when the session opens, never at the finalize.

    A finalize 400 reads as an md5 refusal, which is transient and retries every
    reclaim; the session's 400 closes the output ``invalid_destination``.
    """
    path = tmp_path / "media.bin"
    path.write_bytes(uuid.uuid4().bytes * 64)
    digests = await file_digests(path)
    bucket = storage.Client().bucket(gcs_blob_bucket)
    writer = ChunkedWriter(
        bucket, chunk_bytes=CHUNK, timeout_seconds=60, stop=asyncio.Event(), retry_delays=()
    )
    name = f"media-options/{uuid.uuid4().hex}.bin"
    try:
        with pytest.raises(FileFailed) as caught:
            await writer.write_if_absent(
                name,
                path,
                content_type="application/octet-stream",
                digests=digests,
                options={"storage_class": "NOT-A-CLASS"},
            )
        assert caught.value.reason == MediaReason.INVALID_DESTINATION
        assert bucket.get_blob(name) is None
    finally:
        if (blob := bucket.get_blob(name)) is not None:
            blob.delete()


async def test_a_kept_original_is_copied_server_side_with_its_own_class(
    gcs_permanent_bucket, gcs_blob_bucket, tmp_path
):
    """#388 decision 4 against the service: rewrite, ``ifGenerationMatch=0``, per-object class.

    The original lands in the permanent twin under the issuer's class; the copy takes
    the destination's class, type and stamp, never the source's. The second copy is
    the 412 that reads as already there; other bytes at the name are a conflict.
    """
    path = tmp_path / "media.bin"
    path.write_bytes(uuid.uuid4().bytes * 64)
    digests = await file_digests(path)
    gcs = storage.Client()
    permanent, destination = gcs.bucket(gcs_permanent_bucket), gcs.bucket(gcs_blob_bucket)

    def writer(bucket):
        return ChunkedWriter(
            bucket, chunk_bytes=CHUNK, timeout_seconds=60, stop=asyncio.Event(), retry_delays=()
        )

    run = uuid.uuid4().hex
    kept, copied, taken = (
        f"media-kept/{run}.bin",
        f"media-kept/{run}.copy",
        f"media-kept/{run}.taken",
    )
    try:
        await writer(permanent).write_if_absent(
            kept,
            path,
            content_type="application/octet-stream",
            digests=digests,
            options={"storage_class": "COLDLINE"},
        )
        written = await writer(destination).copy_if_absent(
            copied,
            source_bucket=gcs_permanent_bucket,
            source_name=kept,
            content_type="audio/mp4",
            digests=digests,
            options={"storage_class": "NEARLINE", "cache_control": "public, max-age=60"},
        )
        assert written.created and written.uri == f"gs://{gcs_blob_bucket}/{copied}"
        stored = destination.get_blob(copied)
        assert stored.md5_hash == digests.md5_b64
        assert stored.content_type == "audio/mp4"
        assert stored.storage_class == "NEARLINE"
        assert stored.cache_control == "public, max-age=60"
        assert stored.metadata == {"co-content-sha256": digests.sha256}
        assert permanent.get_blob(kept).storage_class == "COLDLINE"

        again = await writer(destination).copy_if_absent(
            copied,
            source_bucket=gcs_permanent_bucket,
            source_name=kept,
            content_type="audio/mp4",
            digests=digests,
        )
        assert not again.created

        destination.blob(taken).upload_from_string(b"other bytes", if_generation_match=0)
        with pytest.raises(FileFailed) as caught:
            await writer(destination).copy_if_absent(
                taken,
                source_bucket=gcs_permanent_bucket,
                source_name=kept,
                content_type="audio/mp4",
                digests=digests,
            )
        assert caught.value.reason == MediaReason.WRITE_CONFLICT
    finally:
        for bucket, name in ((permanent, kept), (destination, copied), (destination, taken)):
            if (blob := bucket.get_blob(name)) is not None:
                blob.delete()
        assert permanent.get_blob(kept) is None
        assert destination.get_blob(copied) is None and destination.get_blob(taken) is None
