# Independent Research reviewer rollout

The existing editorial worker can run an independent reviewer from its local T3 context. Jorge continues to stage drafts from the hub. The reviewer wakes independently, pulls the next private draft and records a decision using the existing private Research API. The publisher can be enabled after deployed fail-closed checks pass. It waits for an exact passing review and a ready image.

## Shared access and existing work

- The hub currently has a Full Access server-to-server link to editorial-worker `a5804ee1-579b-4164-8a41-5954b4ccb1c1`. Jorge's runtime can see the link and target the worker for delegation. There is no per-Jorge reviewer-only mode on that link.
- The platform runbook at `7c930117` documents the Editorial greenhouse delegation pilot, central browser pairing, and shipping/browser acceptance. The live editorial project lists the completed CyberNews DEV Illustrator and prior outline reviewer contexts, with no editorial-project schedules reported. The hub's CyberNews DEV Illustrator webhook is disabled. Keep the worker, project, browser pairing and project credentials intact. The existing two contexts belong to other work. None is a verified reusable Research reviewer context.
- T3 supports a Read only connection that permits inspection without launching or steering work. The browser's separately paired connection is distinct from the server-to-server link. The link tool returns an existing link as already linked; requesting a lower mode through that operation does not downgrade it. Forgetting a link alone does not revoke the receiver-side session. Inventory the worker's incoming connections and verify an owner-controlled browser session before changing access.

## Rollout sequence

Use a local independent reviewer context and a Read only hub link. Continue unrelated Editorial work from its existing authorized direct worker context. Hold the reviewer credential until hub-origin execution has been removed and the owner retains direct worker access.

1. Confirm no live consumer is using the Full Access link. From the worker's existing access-management session, revoke the hub's operating session. Replace only that environment link with Read only using supported T3 pairing. Preserve the owner browser's separate connection. From the hub verify thread read works, while starting/steering tasks and changing schedules are denied. Confirm there is no second writer-reachable operating connection to the worker. Do not add any reviewer credential until these checks pass.
2. Roll out the Admin image containing the pending queue endpoint. After access isolation passes, bind a dedicated Research reviewer credential to the Admin container via `SV_RESEARCH_REVIEWER_TOKEN`. Use existing private TLS and scope the reviewer connection to the selected editorial worker. Inject the same credential only into that worker's Research reviewer launcher. Set `SV_RESEARCH_MCP_ROLE=reviewer` and `SV_RESEARCH_MCP_ORIGIN=https://admin.example.invalid`. Verify the writer credential cannot use the queue or decision routes.
3. In the authorized local Research reviewer context, review a verified private draft. Read the draft, exact snapshot and external citations, assess whether the paper informs a concrete decision today, and record pass or hold with reasons. Verify that Admin displays the receipt and a repeated queue pull excludes the reviewed draft. Confirm that a held draft stays private and that an applicable passing draft with a ready image releases through the ordinary publisher. Keep editor release available.
4. From that local context, add one recurring non-overlapping wake, initially every two hours. Pull one draft at a time. Keep spend controls and exact draft, evidence and image checks in force for each release.

## Reviewer wake

Use the [reviewer prompt](RESEARCH_REVIEWER_PROMPT.md) for commissioning and recurring wakes. Configure the wake in the worker-native Editorial project. The hub’s read-only link supports monitoring.

Use `research_list_pending_reviews` to get up to ten oldest candidates. Review one current, readable candidate. Use `research_read_review_draft` to retrieve the exact publication fingerprint, then `research_read_review_evidence` for the pinned paper. Check passage support, original citation and external links, and verify that the report identifies a specific cybersecurity decision, audience and evidence limitations. Record a pass only when every check succeeds. Otherwise record a hold with a reason. If a candidate cannot be read or is stale, report its exact version and pins and consider the next candidate. Exit when nothing is ready. A review never calls publication or stages new illustration work.

For the first release, reconcile the stored review receipt against the current draft, evidence snapshot and publication fingerprint. Confirm the queue no longer lists the draft. For a hold, verify it remains private. For a pass, wait for the normal orchestrator and build, then check the exact article in the Research section, the featured illustration and source links, and that the release produced one article. Record the reviewer schedule ID, interval, next wake and first-run outcome separately from the publisher receipt.

## Rollback

Disable auto-publication first if enabled. Pause the reviewer wake, remove the reviewer launcher and Admin reviewer Secret reference, and revoke the reviewer credential. Preserve stored decisions, private drafts and the ordinary writer connection. If restoring hub-origin execution is necessary, revoke the Read only link and re-pair Full Access only after reviewer credential removal and owner approval. Keep the existing browser pairing and other environment links. Restore the preceding Admin image if required. No database migration is needed.
