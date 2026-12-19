import logging
from unittest.mock import Mock

import pytest

from sempervigil import orchestrator, runner, worker

pytestmark = pytest.mark.offline


@pytest.mark.parametrize(
    ("lanes", "expected"),
    [
        ("", ["fetch", "llm_local", "openai", "build"]),
        ("openai", ["fetch", "llm_local", "build"]),
        ("openai, llm_local", ["fetch", "build"]),
    ],
)
def test_launch_admission_skips_only_direct_lanes(monkeypatch, lanes, expected):
    monkeypatch.setenv("SV_DIRECT_PROCESSING_LANES", lanes)
    monkeypatch.setattr(
        orchestrator,
        "_queue_summary",
        lambda conn: {lane: {"queued": 1} for lane in orchestrator._RUNNER_LAUNCH_TYPES},
    )
    monkeypatch.setattr(orchestrator, "count_pending_jobs", lambda conn, job_type: 0)
    enqueue = Mock()
    monkeypatch.setattr(orchestrator, "_enqueue_launch_job", enqueue)

    assert orchestrator._tick_runner_launches(object(), logging.getLogger()) == len(expected)
    assert [call.kwargs["queue_name"] for call in enqueue.call_args_list] == expected


@pytest.mark.parametrize("lane", ["fetch", "fetch_public", "build", "discovery"])
def test_direct_mode_rejects_other_roles(monkeypatch, lane):
    monkeypatch.setenv("SV_DIRECT_PROCESSING_LANES", lane)
    with pytest.raises(ValueError, match=lane):
        runner.direct_processing_lanes()


def test_direct_runner_respects_slots_and_worker_allowlist(monkeypatch):
    monkeypatch.setenv("SV_DIRECT_PROCESSING_LANES", "openai")
    monkeypatch.setenv("SV_OPENAI_MAX_ACTIVE", "2")
    monkeypatch.setenv("SV_WORKER_ONLY_TYPES", "event_fact_curate,fetch_article_content")
    monkeypatch.setenv("SV_RUNNER_LEASE_SECONDS", "90")
    admission = Mock()
    monkeypatch.setattr(runner, "init_db", lambda: admission)
    direct = Mock(return_value=0)
    monkeypatch.setattr(worker, "run_once", direct)
    monkeypatch.setattr(runner, "claim_next_job", Mock(side_effect=AssertionError("launcher claim")))
    acquire = Mock(side_effect=[False, False, False, True])
    monkeypatch.setattr(runner, "try_acquire_lease", acquire)

    assert runner.run_once("processor", "openai") == runner._RUNNER_IDLE
    direct.assert_not_called()
    assert runner.run_once("processor", "openai") == 0

    assert [call.args[1] for call in acquire.call_args_list] == [
        "direct_processing:openai:0",
        "direct_processing:openai:1",
    ] * 2
    direct.assert_called_once_with(
        "processor", ["event_fact_curate"], queue_name="openai", lease_seconds=90
    )
    admission.commit.assert_called_once_with()
    assert admission.close.call_count == 2


def test_direct_runner_releases_slot_on_exception(monkeypatch):
    monkeypatch.setenv("SV_DIRECT_PROCESSING_LANES", "llm_local")
    admission = Mock()
    monkeypatch.setattr(runner, "init_db", lambda: admission)
    monkeypatch.setattr(runner, "try_acquire_lease", lambda *args: True)
    monkeypatch.setattr(worker, "run_once", Mock(side_effect=RuntimeError("lost connection")))

    with pytest.raises(RuntimeError, match="lost connection"):
        runner.run_once("processor", "llm_local")

    admission.close.assert_called_once_with()
