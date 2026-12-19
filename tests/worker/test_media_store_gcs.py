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

from src.core.errors import TransientMediaError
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
