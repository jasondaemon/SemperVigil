# Private DEV breach intake

[Implementation issue 47](https://github.com/jasondaemon/SemperVigil/issues/47) follows the [reviewed discovery record](https://github.com/jasondaemon/SemperVigil/issues/46#issuecomment-1862). Migration `pg_breach_intake_083` creates the private evidence tables and seeds the surveyed authority catalog with every connector disabled.

## Bounded checks

Use the ordinary DEV worker with the installed application dependency `pypdf`. Both `SV_ENV=dev` and `SV_BREACH_INTAKE_DEV=1` are required in the executing process. Enable only the source IDs in the intended check using the DEV database connection. The example leaves recurring intake under operator control. Keep the flag off in the orchestrator for one-shot work.

```sh
python - <<'PY'
from sempervigil.breach_jobs import JOB_TYPE, MAX_ATTEMPTS, dev_enabled
from sempervigil.storage import enqueue_job, init_db

assert dev_enabled(), "Explicit DEV environment required"
conn = init_db()
source_id = "ca"
conn.execute("UPDATE breach_sources SET enabled=true WHERE id=%s", (source_id,))
conn.commit()
job_id = enqueue_job(conn, JOB_TYPE, {"source_id": source_id, "limit": 6},
                     dedupe=True, max_attempts=MAX_ATTEMPTS)
print(job_id)
conn.close()
PY
sempervigil-worker --once --queue fetch --only-job-types breach_check
```

Repeat with `de`, `wa`, and `vt` where official HTTPS access is available. Run the same job again to check idempotence: the source should show a new check, with zero new notices and zero changed observations when the upstream versions match. A changed source row, attachment URL, or PDF hash should appear as a new immutable observation. Document versions deduplicate by notice, role, and byte hash. A delayed retry remains in the ordinary queue under the same job ID. Keep repeated manual enqueueing behind the recorded `Retry-After` and avoid parallel checks against the same authority.

Where DEV has no authority egress, run `python -m sempervigil.breach_replay capture ca /private/dev-capture-ca --limit 6` with the reviewed image source on the existing operator HTTPS path. Move only the private capture directory through the established DEV staging path. Enable the intended DEV source as above, then run `python -m sempervigil.breach_replay replay /private/dev-capture-ca` in the existing scheduler-off DEV worker with the DEV database binding. Repeat the same manifest to verify deduplication. The capture manifest records the retrieval time, official response URL, content type and file hash. The resulting check ID includes the manifest SHA and the check records `operator_replay`. Replay leaves live due and success timestamps intact. Normal job payloads cannot choose replay mode. This receipt establishes bounded real-source import. An ordinary live schedule still requires a DEV collector runtime with authority egress.

## Coverage and inspection

- CA reconciles six recent HTML rows against the CSV and follows bounded official detail and sample-letter links. Incident date lists retain their original semantics, and the organization is the notifier.
- DE uses the official dated Socrata window with system row IDs. The consumer notice date, Delaware affected count, and reported total remain distinct. Follow only the supplied official sample-letter link.
- WA uses the official dated Socrata window with source IDs. State counts cover Washington residents. The API rows lack a corroborated attachment URL, so the intake stores structured evidence with document extraction marked not applicable.
- VT uses the summary table only. The DEV identity is the reported date and normalized reporting organization. Ambiguous keys in the selected window fail the check. The table does not expose sample links or durable IDs, so edits to identity fields require source review.

Each successful recurring check reads the latest six rows as an overlap. To run that schedule, enable the intended source rows and both DEV flags in the orchestrator and worker. The orchestrator admits one due source per tick, with daily cadence for CA, DE, and WA and weekly cadence for VT. Older pages, undated API rows, and a historical cursor are outside this bounded pilot. Failed or empty checks preserve previously held records.

Document counts count retained versions. `ocr_needed` means all inspected pages lacked embedded text, and `partial_text` means some lacked embedded text. Encrypted and out-of-bound page counts are unsupported. Extraction and retrieval failures are separate from these states. Each page keeps its page number and records whether embedded text was present and whether any was cut by the retention limit. One file is capped at 5 MiB, with a 200-page limit, 80,000 characters of retained text, and a 20-second extractor timeout.

Verified PDF bytes remain in private PostgreSQL under SHA-256, with a 128 MiB global stop at admission. Check, observation, document and extraction evidence is append-only. Pause a source by disabling its registry entry, or pause the scheduler and workers through the DEV flag. Keep database backups and any exported evidence under the existing private DEV boundary.
