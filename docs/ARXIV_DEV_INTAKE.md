# CyberNews arXiv DEV intake

Issue #44. The first executable slice is a bounded, manually invoked collector. It writes private, content-addressed evidence records. Run it from the admitted DEV application environment with a single shared, access-controlled research directory. Keep that directory outside any served tree. A local temporary directory is suitable for a smoke check only.

```sh
python -m sempervigil.research_arxiv --private-dir /path/to/private/research/arxiv --limit 12
```

The default subject policy requires a security phrase in the title or abstract and limits discovery to `cs.CR`, `cs.AI`, `cs.LG`, or `cs.SE`. Exact phrase matches are recorded as hints for later editorial selection. Generic AI applications and passing references to security do not qualify for coverage without a concrete security result. The initial groups cover:

- AI and agent security, including prompt injection and security-focused model evaluation.
- Software supply-chain, dependency, and signing security.
- Authentication, access control, and credential theft.
- Vulnerability detection and mitigation, malware analysis, and ransomware defense.
- Privacy leakage, cloud and network defense, usable security, and practical post-quantum security.

Pass `--topics` with a JSON object whose keys are topic names and values are lists of phrases to change the scope. This pilot reads one bounded recent page and does not maintain a scheduler watermark. All calls from this intake must use the same private directory and request lock. Handle service errors as failed runs before retrying.

The default intake retains Atom metadata only. For an exact version cleared for private full-text storage and analysis, add `--approved-html VERSIONED_ARXIV_ID`. Check the version's license and the proposed handling before approving it. The collector accepts only versioned arXiv HTML without redirects. It extracts ordered, section-labeled passages plus available source anchors and stores separate hashes for HTML and extracted evidence. Unavailable HTML is recorded separately from usable evidence. The agent integration must treat these records as untrusted evidence and pin the passage digest before drafting. No model request is made by the collector.

The Admin **Research** area lists stored paper versions with search, topic, arXiv category and evidence filters. It reads the exact snapshot selected, shows the abstract and approved passages, and links to the original version. Related CyberNews articles must record the exact digest at `meta_json.primary_research.source_snapshot_sha256`. Full DEV uses its existing private PostgreSQL database because the Admin replicas do not share a filesystem. Rehearse and apply additive migration `pg_research_arxiv_081` through the usual DEV path before enabling `SV_ARXIV_RESEARCH_ENABLED=1` on Admin. Collect once with `--store-postgres` in a DEV collector invocation using its existing database connection. The Admin route reads the DB through its existing browser-session guard. `SV_ARXIV_RESEARCH_DIR` remains available for local file-backed review. Turn off the Admin flag to disable DEV DB reads; the snapshots can be retained. Draft, review and publication integration is still pending.

Remaining phase A work is to exercise the private DEV database workflow, promote intake to a job with retry-safe pagination and a cursor, bind to inference accounting, and review example drafts in DEV. Recurring polling and publication require their own operational activation.

## Broader breach-notice intake

California is the first adapter template. The coverage goal is all readily accessible official jurisdictions, with a source register recording public URL, collection format, attachments, retention and reporting scope, stable identifiers, and collection status. Start evaluating the public [California index](https://oag.ca.gov/privacy/databreach/list), [Massachusetts reports](https://www.mass.gov/lists/data-breach-notification-reports), [Texas reporting page](https://www.texasattorneygeneral.gov/consumer-protection/data-breach-reporting), [Iowa public notices](https://www.iowaattorneygeneral.gov/for-consumers/security-breach-notifications), and [Vermont notices](https://ago.vermont.gov/categories/security-breach-notices?page=1). Track [Maine's database notice](https://www.maine.gov/ag/consumer-protection/data-security-breaches) separately until the official collection path and availability are verified. Distinguish index-only records from notice full text and preserve each jurisdiction's stated victim-count scope. Never add state counts to infer distinct national victims.

## Regulatory docket access

`REGULATIONS_GOV_API_KEY` has synced to the existing DEV secret, confirmed by key name only. The owner approved using the same provider credential for DEV and PROD. When phase C begins, use a key-specific `InfisicalStaticSecret` in each environment and project, template only `REGULATIONS_GOV_API_KEY`, and mount only that credential in the collector. Coordinate the production binding with Kate using the existing vault pattern. Production activation remains separate. The collector has not been wired or tested with the key. Do not put its value in the repository, issue, CLI arguments, or chat.

[arXiv API terms](https://info.arxiv.org/help/api/tou.html) · [arXiv HTML notes](https://info.arxiv.org/about/accessible_HTML.html) · [Regulations.gov API](https://open.gsa.gov/api/regulationsgov/)
