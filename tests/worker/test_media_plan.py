"""The media command's checks and its source classification (#362): pure, no I/O."""

from datetime import UTC, datetime

import pytest
from co_core.pure.models.changes import ContentMediaCommand, MediaDestination

from src.core.errors import MediaReason, PermanentMediaError
from src.worker.media_plan import (
    ANALYSIS,
    DEFAULT_INVINTUS_CLIENT,
    Drive,
    Http,
    Invintus,
    Keep,
    YouTube,
    check_keep,
    check_outputs,
    classify_source,
)


def _command(outputs, stems=None, *, destination=True, url="https://example.org/a.mp3"):
    return ContentMediaCommand(
        occurred_at=datetime(2026, 12, 18, tzinfo=UTC),
        command_id="01JMEDIA",
        url=url,
        info_source_id="src-1",
        outputs=outputs,
        destination=(
            MediaDestination(
                provider="gcs",
                credentials_alias="gcs-media",
                stems=stems if stems is not None else {},
                info_item_rep_spec_id="rs-1",
            )
            if destination
            else None
        ),
    )


def _refused(call, reason=MediaReason.INVALID_REQUEST_OPTIONS):
    with pytest.raises(PermanentMediaError) as caught:
        call()
    assert caught.value.reason == reason
    return caught.value


# The outputs.


def test_the_outputs_come_back_in_the_commands_order():
    command = _command(
        ["audio_rendition", ANALYSIS, "full"],
        {"audio_rendition": "a/b-audio", "full": "a/b-video"},
    )

    assert check_outputs(command) == ("audio_rendition", ANALYSIS, "full")


def test_analysis_alone_needs_no_destination():
    assert check_outputs(_command([ANALYSIS], destination=False)) == (ANALYSIS,)


def test_no_outputs_is_refused():
    _refused(lambda: check_outputs(_command([], destination=False)))


def test_an_unknown_output_is_refused_and_named():
    error = _refused(lambda: check_outputs(_command(["thumbnail"], destination=False)))
    assert "thumbnail" in str(error)


def test_a_repeated_output_is_refused():
    _refused(lambda: check_outputs(_command([ANALYSIS, ANALYSIS], destination=False)))


def test_a_kept_output_without_a_destination_is_refused():
    _refused(lambda: check_outputs(_command(["full"], destination=False)))


def test_a_destination_for_analysis_alone_is_refused():
    _refused(lambda: check_outputs(_command([ANALYSIS], {})))


def test_a_stem_missing_for_a_kept_output_is_refused():
    _refused(lambda: check_outputs(_command(["full", "audio_track"], {"full": "a/video"})))


def test_a_stem_for_an_output_not_requested_is_refused():
    _refused(
        lambda: check_outputs(_command(["full"], {"full": "a/video", "audio_track": "a/audio"}))
    )


def test_a_blank_stem_is_refused():
    _refused(lambda: check_outputs(_command(["full"], {"full": "  "})))


# The source.


@pytest.mark.parametrize(
    "url",
    [
        "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
        "https://youtube.com/watch?v=dQw4w9WgXcQ&t=10s",
        "https://m.youtube.com/watch?v=dQw4w9WgXcQ",
        "https://youtu.be/dQw4w9WgXcQ?si=abc",
        "https://www.youtube.com/live/dQw4w9WgXcQ",
        "https://www.youtube.com/embed/dQw4w9WgXcQ",
        "https://www.youtube.com/shorts/dQw4w9WgXcQ",
    ],
)
def test_a_youtube_url_becomes_its_canonical_watch_url(url):
    """yt-dlp only ever sees the canonical form, so a command can't steer it to another
    extractor through a URL that merely starts at YouTube."""
    assert classify_source(url) == YouTube(
        video_id="dQw4w9WgXcQ", url="https://www.youtube.com/watch?v=dQw4w9WgXcQ"
    )


@pytest.mark.parametrize(
    "url",
    [
        "https://www.youtube.com/",
        "https://www.youtube.com/watch?v=short",
        "https://www.youtube.com/playlist?list=PL123",
        "https://www.youtube.com/@wslcb",
    ],
)
def test_a_youtube_url_naming_no_video_is_unsupported(url):
    _refused(lambda: classify_source(url), MediaReason.UNSUPPORTED_SOURCE)


@pytest.mark.parametrize(
    "url",
    [
        "https://tvw.org/watch/?eventID=2024011234",
        "https://www.tvw.org/watch?eventID=2024011234",
        "https://tvw.org/watch/?eventID=2024011234&autoStartStream=true",
        # The archive page's form, which Gate B also reads (cli scripts/gate_b.py, CR 15).
        "https://tvw.org/video/senate-labor-and-commerce-2024011234/",
        "https://tvw.org/video/senate-labor-and-commerce-2024011234",
    ],
)
def test_a_tvw_watch_url_gives_only_its_event_id(url):
    """Never fetched: TVW's watch page refuses automation (cli#1557)."""
    assert classify_source(url) == Invintus(
        event_id="2024011234", client_id=DEFAULT_INVINTUS_CLIENT
    )


def test_a_url_naming_its_client_keeps_it():
    assert classify_source(
        "https://tvw.org/watch/?clientID=1234567890&eventID=2024011234"
    ) == Invintus(event_id="2024011234", client_id="1234567890")


def test_the_default_client_is_tvws():
    assert DEFAULT_INVINTUS_CLIENT == "9375922947"


@pytest.mark.parametrize(
    "url",
    [
        "https://tvw.org/watch/",
        "https://tvw.org/watch/?eventID=abc",
        "https://tvw.org/video/some-hearing/",
    ],
)
def test_a_tvw_url_without_a_numeric_event_id_is_unsupported(url):
    _refused(lambda: classify_source(url), MediaReason.UNSUPPORTED_SOURCE)


def test_an_invintus_player_url_is_resolved_like_tvws():
    assert classify_source(
        "https://player.invintus.com/?clientID=9375922947&eventID=2024011234"
    ) == Invintus(event_id="2024011234", client_id="9375922947")


@pytest.mark.parametrize(
    "url",
    [
        "https://m-download.invintus.com/9375922947/abc123.mp4",
        "https://storage.googleapis.com/co-gcs-example/a/b.mp3",
        "https://example.org/hearing.mp3",
    ],
)
def test_any_other_http_url_is_plain_http(url):
    assert classify_source(url) == Http(url=url)


@pytest.mark.parametrize(
    "url",
    [
        "https://drive.google.com/file/d/1AbC/view",
        "https://docs.google.com/uc?id=1AbC",
    ],
)
def test_a_drive_url_is_drive(url):
    assert classify_source(url) == Drive(url=url)


@pytest.mark.parametrize(
    "url", ["ftp://example.org/a.mp3", "file:///etc/passwd", "https:///nohost", "not a url"]
)
def test_a_url_that_is_not_http_with_a_host_is_not_fetchable(url):
    _refused(lambda: classify_source(url), MediaReason.NOT_FETCHABLE)


# Keeping the originals (#388): the issuer's opt-in, refused before any request when malformed.


def _keeping(keep, storage_class=None):
    return _command([ANALYSIS], destination=False).model_copy(
        update={"keep_originals": keep, "kept_storage_class": storage_class}
    )


def test_without_the_opt_in_nothing_is_kept():
    assert check_keep(_keeping(False)) is None


def test_the_opt_in_with_no_class_keeps_at_the_bucket_default():
    assert check_keep(_keeping(True)) == Keep(storage_class=None)


@pytest.mark.parametrize("storage_class", ["STANDARD", "NEARLINE", "COLDLINE", "ARCHIVE"])
def test_each_gcs_class_is_kept_as_asked(storage_class):
    assert check_keep(_keeping(True, storage_class)) == Keep(storage_class=storage_class)


def test_an_unknown_class_is_refused_before_any_request():
    error = _refused(lambda: check_keep(_keeping(True, "GLACIER")))
    assert "GLACIER" in str(error)


def test_a_class_without_the_opt_in_is_refused():
    """The issuer asked for a class of nothing: refused, not ignored (decision 1)."""
    error = _refused(lambda: check_keep(_keeping(False, "COLDLINE")))
    assert "keep_originals" in str(error)
