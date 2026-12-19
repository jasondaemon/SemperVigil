The owner can approve the exact independently reviewed revision for a specific
time in Jorge's existing chat. Submit that approval with an offset-aware ISO
8601 timestamp in `events_mark_editorial_approved.approval.publish_at`. An
ordinary approval omits the timestamp. The revision and saved digest remain the
approval boundary.

Apply schema.sql before enabling scheduling. The ordinary illustrator may
prepare the approved artwork ahead of time. The publisher filters its candidates
by the scheduled time, then checks again when recording activation. Enable
`SV_EDITORIAL_SCHEDULING_ENABLED=1` on the orchestrator to admit a regular build
when an approved scheduled editorial becomes due and its artwork is ready.
Admin and the writer status tool show the saved time. Saving a new revision
supersedes the approved revision and requires fresh review and approval.
