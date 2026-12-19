from sempervigil import runner, worker
from sempervigil.storage import claim_next_job, enqueue_job, init_db, try_acquire_lease
from sempervigil.utils import utc_now_iso_offset


def test_direct_runner_recovers_stale_claim_after_restart(monkeypatch):
    monkeypatch.setenv("SV_DIRECT_PROCESSING_LANES", "openai")
    monkeypatch.setenv("SV_WORKER_ONLY_TYPES", "build_daily_brief")
    monkeypatch.setenv("SV_OPENAI_MAX_ACTIVE", "1")
    monkeypatch.setenv("SV_WORKER_SCHEDULER_HOOKS_ENABLED", "0")
    monkeypatch.setattr(worker, "ensure_runtime_dirs", lambda paths: None)
    monkeypatch.setattr(worker, "set_umask_from_env", lambda: None)
    conn = init_db()
    first_runner = init_db()
    job_ids = []
    try:
        job_id = enqueue_job(conn, "build_daily_brief", {}, priority=1000)
        job_ids.append(job_id)
        launcher_id = enqueue_job(conn, "launch_openai_worker", {"queue_name": "openai"})
        job_ids.append(launcher_id)
        assert try_acquire_lease(first_runner, "direct_processing:openai:0", "first", 1500)
        claim = claim_next_job(
            first_runner, "first", allowed_types=["build_daily_brief"],
            allowed_queues=["openai"], lease_seconds=1500,
        )
        assert claim is not None and claim.id == job_id
        first_runner.commit()
        assert runner.run_once("second", "openai") == runner._RUNNER_IDLE
        first_runner.close()

        # A restart alone must not take a claim whose heartbeat is still fresh.
        assert runner.run_once("second", "openai") == runner._RUNNER_IDLE
        stale_at = utc_now_iso_offset(seconds=-86400)
        future_expiry = utc_now_iso_offset(seconds=86400)
        conn.execute(
            """
            UPDATE jobs
            SET locked_at = %s, heartbeat_at = %s, lease_expires_at = %s
            WHERE id = %s
            """,
            (stale_at, stale_at, future_expiry, job_id),
        )
        conn.commit()
        # A stale heartbeat alone cannot steal an unexpired explicit lease.
        assert runner.run_once("second", "openai") == runner._RUNNER_IDLE
        conn.execute("UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (stale_at, job_id))
        conn.commit()

        assert runner.run_once("second", "openai") == 0
        row = conn.execute("SELECT status, result_json FROM jobs WHERE id = %s", (job_id,)).fetchone()
        assert row[0] == "succeeded"
        assert "daily_brief_removed" in row[1]
        launcher = conn.execute("SELECT status FROM jobs WHERE id = %s", (launcher_id,)).fetchone()
        assert launcher == ("queued",)
    finally:
        first_runner.close()
        for job_id in job_ids:
            conn.execute("DELETE FROM jobs WHERE id = %s", (job_id,))
        conn.commit()
        conn.close()
