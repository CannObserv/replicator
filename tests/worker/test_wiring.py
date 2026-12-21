"""What a command kind's wiring hands run() (#399)."""

import logging

from src.worker.loop import MEDIA_SPEC
from src.worker.wiring import LoopArgs, close_logged


def test_a_loop_s_arguments_are_run_loop_s_own_bar_client_and_stop():
    args = LoopArgs(
        consumer="consumer",
        group="group",
        settings="settings",
        handler="handler",
        reporter="reporter",
        spec=MEDIA_SPEC,
    )

    assert args.kwargs() == {
        "consumer": "consumer",
        "group": "group",
        "settings": "settings",
        "handler": "handler",
        "reporter": "reporter",
        "spec": MEDIA_SPEC,
        "own_pending": None,
    }


async def test_a_logged_close_names_its_failure_and_swallows_it(caplog):
    logger = logging.getLogger("tests.wiring")

    async def failing():
        raise RuntimeError("boom")

    with caplog.at_level("WARNING", logger="tests.wiring"):
        await close_logged(failing, logger=logger, message="failed to close a thing", alias="a")

    (record,) = caplog.records
    assert record.getMessage() == "failed to close a thing"
    assert record.alias == "a"
    assert record.error == "RuntimeError: boom"
