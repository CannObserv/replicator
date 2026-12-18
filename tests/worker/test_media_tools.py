"""ffprobe parsing, the ffmpeg recipes, and the subprocess seam (#362).

The recipes are pinned argv-for-argv: ``analysis-audio/1`` names a recipe, and Gate B's
digests rest on it (archiver#410 §3). The ``media``-marked tests run the host's real
ffmpeg and fail, never skip, when it is missing.
"""

import asyncio
import shutil
import sys
from pathlib import Path

import pytest

from src.worker.media_tools import (
    ANALYSIS_RECIPE,
    Probe,
    ToolError,
    analysis_argv,
    audio_copy_plan,
    media_type_for,
    parse_probe,
    probe,
    remux_plan,
    run_tool,
    to_us,
    tool_versions,
)

# ffprobe -show_format -show_streams -of json, trimmed to what is read.
TVW_MP4 = {
    "format": {
        "format_name": "mov,mp4,m4a,3gp,3g2,mj2",
        "start_time": "0.000000",
        "duration": "7213.504000",
    },
    "streams": [
        {
            "index": 0,
            "codec_type": "video",
            "codec_name": "h264",
            "disposition": {"attached_pic": 0},
        },
        {
            "index": 1,
            "codec_type": "audio",
            "codec_name": "aac",
            "disposition": {"attached_pic": 0},
        },
    ],
}
TVW_MP3 = {
    "format": {"format_name": "mp3", "start_time": "0.025057", "duration": "7213.440000"},
    "streams": [
        {"index": 0, "codec_type": "audio", "codec_name": "mp3"},
        # Cover art: a "video" stream that is a picture, not a track.
        {
            "index": 1,
            "codec_type": "video",
            "codec_name": "mjpeg",
            "disposition": {"attached_pic": 1},
        },
    ],
}
YT_AUDIO = {
    "format": {
        "format_name": "matroska,webm",
        "start_time": "-0.007000",
        "duration": "3600.021000",
    },
    "streams": [{"index": 0, "codec_type": "audio", "codec_name": "opus"}],
}


# Microseconds.


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("0.000000", 0),
        ("0.025057", 25_057),
        ("-0.007000", -7_000),
        ("7213.504000", 7_213_504_000),
        ("1.0000005", 1_000_000),  # half to even: no float anywhere
        ("1.0000015", 1_000_002),
        ("N/A", None),
        (None, None),
        ("", None),
    ],
)
def test_seconds_become_integer_microseconds_exactly(value, expected):
    assert to_us(value) == expected


# The probe.


def test_a_tvw_video_probes_as_video_mp4():
    probed = parse_probe(TVW_MP4)

    assert probed.has_video and probed.has_audio
    assert probed.start_us == 0
    assert probed.duration_us == 7_213_504_000
    assert media_type_for(probed) == "video/mp4"


def test_cover_art_does_not_make_an_mp3_a_video():
    probed = parse_probe(TVW_MP3)

    assert not probed.has_video
    assert media_type_for(probed) == "audio/mpeg"
    assert probed.start_us == 25_057


def test_youtube_bestaudio_is_audio_webm_with_a_negative_start():
    """A start may be negative (co-core's MediaFetched); a duration may not."""
    probed = parse_probe(YT_AUDIO)

    assert media_type_for(probed) == "audio/webm"
    assert probed.start_us == -7_000


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {
                "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2"},
                "streams": [{"codec_type": "audio", "codec_name": "aac"}],
            },
            "audio/mp4",
        ),
        (
            {
                "format": {"format_name": "matroska,webm"},
                "streams": [
                    {"codec_type": "video", "codec_name": "vp9"},
                    {"codec_type": "audio", "codec_name": "opus"},
                ],
            },
            "video/webm",
        ),
        (
            {
                "format": {"format_name": "matroska,webm"},
                "streams": [
                    {"codec_type": "video", "codec_name": "h264"},
                    {"codec_type": "audio", "codec_name": "aac"},
                ],
            },
            "video/x-matroska",
        ),
        (
            {
                "format": {"format_name": "ogg"},
                "streams": [{"codec_type": "audio", "codec_name": "opus"}],
            },
            "audio/ogg",
        ),
        (
            {
                "format": {"format_name": "matroska,webm"},
                "streams": [{"codec_type": "audio", "codec_name": "aac"}],
            },
            None,
        ),
        (
            {
                "format": {"format_name": "flv"},
                "streams": [{"codec_type": "video", "codec_name": "h264"}],
            },
            None,
        ),
        ({"format": {"format_name": "mp3"}, "streams": []}, None),
    ],
)
def test_only_types_with_a_registered_extension_are_named(payload, expected):
    """co-core's ``extension_for_media_type`` maps seven media types; anything else would
    land as ``.bin``, so it is no media type here."""
    assert media_type_for(parse_probe(payload)) == expected


def test_a_probe_with_no_duration_reports_none():
    probed = parse_probe({"format": {"format_name": "mp3"}, "streams": [{"codec_type": "audio"}]})

    assert probed.duration_us is None and probed.start_us is None


def test_a_negative_duration_is_none_not_a_lie():
    probed = parse_probe({"format": {"format_name": "mp3", "duration": "-1.0"}, "streams": []})

    assert probed.duration_us is None


# The recipes.


def test_the_analysis_recipe_is_the_decisions_byte_for_byte():
    """archiver#410 §3: the ANALYSIS + BITEXACT lists of cannobserv's align_fixtures.py."""
    assert ANALYSIS_RECIPE == (
        "-vn",
        "-ac",
        "1",
        "-ar",
        "16000",
        "-c:a",
        "libopus",
        "-b:a",
        "24k",
        "-fflags",
        "+bitexact",
        "-flags:a",
        "+bitexact",
        "-map_metadata",
        "-1",
        "-f",
        "ogg",
    )


def test_the_analysis_argv_reads_a_local_file_only(tmp_path):
    argv = analysis_argv(tmp_path / "in.mp3", tmp_path / "out.ogg")

    assert argv[0] == "ffmpeg"
    # No network: an input option, before -i.
    assert argv[argv.index("-protocol_whitelist") + 1] == "file"
    assert argv.index("-protocol_whitelist") < argv.index("-i")
    assert argv[argv.index("-i") + 1] == str(tmp_path / "in.mp3")
    tail = argv[argv.index("-i") + 2 :]
    assert tuple(tail[: len(ANALYSIS_RECIPE)]) == ANALYSIS_RECIPE
    assert tail[-1] == str(tmp_path / "out.ogg")
    assert "-nostdin" in argv


@pytest.mark.parametrize(
    ("codec", "fmt", "media_type"),
    [
        ("aac", "mp4", "audio/mp4"),
        ("opus", "webm", "audio/webm"),
        ("vorbis", "webm", "audio/webm"),
        ("mp3", "mp3", "audio/mpeg"),
    ],
)
def test_the_stream_copy_keeps_the_codec_in_a_container_that_holds_it(
    tmp_path, codec, fmt, media_type
):
    probed = Probe(
        format_names=("mov",),
        has_video=True,
        has_audio=True,
        audio_codec=codec,
        video_codec="h264",
        start_us=0,
        duration_us=1,
    )

    plan = audio_copy_plan(probed, tmp_path / "in", tmp_path / "out")

    assert plan.media_type == media_type
    assert plan.argv[plan.argv.index("-f") + 1] == fmt
    assert ["-c:a", "copy"] == plan.argv[plan.argv.index("-c:a") : plan.argv.index("-c:a") + 2]
    assert "-vn" in plan.argv


def test_a_codec_no_kept_container_holds_is_none(tmp_path):
    probed = Probe(
        format_names=("mov",),
        has_video=True,
        has_audio=True,
        audio_codec="pcm_s16le",
        video_codec="h264",
        start_us=0,
        duration_us=1,
    )

    assert audio_copy_plan(probed, tmp_path / "in", tmp_path / "out") is None


@pytest.mark.parametrize(
    ("video", "audio", "fmt", "media_type"),
    [
        ("vp9", "opus", "webm", "video/webm"),
        ("av1", "opus", "webm", "video/webm"),
        ("h264", "aac", "mp4", "video/mp4"),
        ("av1", "aac", "mp4", "video/mp4"),
        ("h264", "opus", "matroska", "video/x-matroska"),
    ],
)
def test_the_remux_copies_both_streams_into_a_container_that_holds_them(
    tmp_path, video, audio, fmt, media_type
):
    plan = remux_plan(video, audio, tmp_path / "v", tmp_path / "a", tmp_path / "out")

    assert plan.media_type == media_type
    assert plan.argv[plan.argv.index("-f") + 1] == fmt
    assert ["-c", "copy"] == plan.argv[plan.argv.index("-c") : plan.argv.index("-c") + 2]
    assert plan.argv.count("-protocol_whitelist") == 2


# The subprocess seam.


async def test_a_tool_that_fails_raises_with_its_stderr():
    with pytest.raises(ToolError, match="boom"):
        await run_tool([sys.executable, "-c", "import sys; sys.stderr.write('boom'); sys.exit(3)"])


async def test_a_tool_returns_its_stdout():
    out = await run_tool([sys.executable, "-c", "print('ok')"])

    assert out.strip() == b"ok"


async def test_a_cancelled_tool_is_killed(tmp_path):
    """A stop or the deadline must not leave a child running past the worker."""
    marker = tmp_path / "pid"
    child = f"import os, time; open({str(marker)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
    task = asyncio.create_task(run_tool([sys.executable, "-c", child]))
    for _ in range(100):
        if await asyncio.to_thread(_text_or_empty, marker):
            break
        await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    pid = int(await asyncio.to_thread(marker.read_text))
    status = await asyncio.to_thread(_text_or_empty, Path(f"/proc/{pid}/status"))
    assert not status or "zombie" in status.lower()


def _text_or_empty(path: Path) -> str:
    try:
        return path.read_text()
    except FileNotFoundError:
        return ""


async def test_a_tool_sees_no_inherited_secrets(monkeypatch):
    monkeypatch.setenv("REPLICATOR_SECRET_THING", "do-not-leak")

    out = await run_tool([sys.executable, "-c", "import os; print(sorted(os.environ))"])

    assert b"REPLICATOR_SECRET_THING" not in out


# The host's real tools.


@pytest.mark.media
async def test_the_real_tools_report_their_versions():
    assert shutil.which("ffmpeg"), "ffmpeg is not installed — see docs/TESTING.md"

    versions = await tool_versions()

    assert versions["ffmpeg"]
    assert versions["libopus"].startswith("libopus ")
    assert versions["yt-dlp"]


@pytest.mark.media
async def test_the_real_recipe_makes_mono_16k_opus(tmp_path):
    source = tmp_path / "tone.wav"
    await run_tool(
        [
            "ffmpeg",
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=2",
            "-ac",
            "2",
            "-ar",
            "44100",
            str(source),
        ]
    )
    out = tmp_path / "a.ogg"

    await run_tool(analysis_argv(source, out))
    probed = await probe(out)

    assert media_type_for(probed) == "audio/ogg"
    assert probed.audio_codec == "opus"
    # Bit-exact: twice gives the same bytes.
    again = tmp_path / "b.ogg"
    await run_tool(analysis_argv(source, again))
    assert out.read_bytes() == again.read_bytes()
