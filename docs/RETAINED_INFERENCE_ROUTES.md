# Retained inference routes for issue #25

## Provider-configured cutover

The existing task/profile owns the model, prompt, schema and limits. The provider connection owns the endpoint and vaulted credential. Adapter policy resolves protocol, endpoint restrictions and canonical budget admission. A worker must not infer provider choice from a name or attempt an unconfigured fallback. The following dispositions require runtime evidence before activation.

| Entry points | Disposition and remaining proof |
| --- | --- |
| Article summary and context, article/CVE product and actor extraction | Migrate six routes using pinned revisions. Prove current-renderer quality by route, no fallback on ambiguous charges, and configurable compatible bindings in the generic worker. |
| Article-to-event classification and web-source validation | Migrate explicit configured model stages and retain intended deterministic validation. Remove implicit model fallback. |
| Legacy event narrative and revalidation | Keep a guarded, explicitly routed bridge for narrative until V2 qualifies. Retire the dormant legacy model revalidation leg after queue disposition. |
| Private article evidence/applicability and base, scoped, paired, deconstruction, and claim-support event review | Migrate through shared adapter policy with official-only private endpoint restrictions and budget admission before HTTP. Preserve deterministic paths, evidence validation and opt-in controls. |
| Hosted article brief, applicability, and ambiguous-kind adjudication | Retire the dormant fork if no operational consumers remain. If retained, configure all three phases and remove error-driven local fallback. |
| Analyst source reports V1 and V2, initial/successor, preserved/manual, correction and verification | Migrate each V2 phase. Keep per-report token ceilings alongside the canonical USD ledger. Retire V1 generation after queue drain and rollback review. Preserve historical artifacts and publication gates. |
| Composition, audit, repair, fact curation | Migrate four explicit paid profiles. Replace provider-name selection and verify endpoint, cap and usage for every phase. |
| Admin model/profile tests and standalone probes | Bound billable tests through canonical admission. Preserve OpenAI model metadata checks. Retire direct probes and the unused legacy router after reference checks. Daily brief inference is already disabled. |

The bounded V2 child deliberately receives no database credentials or monthly cap. The parent must reserve on the canonical ledger before spawning, bind the admission to the exact request, settle on a valid response, and retain an ambiguous hold when delivery or usage is unknown. The child continues to enforce the hard deadline without database access.

This inventory describes source reachability at `f4915de`. Active means a
retained application handler can call a model when admitted and configured.
Dormant means an explicit pilot, private, or legacy opt-in is required. Retired
means the handler no longer runs inference. These states describe code. Record
enabled configuration and observed use independently for each deployment.

| Route or family | State | Provider selection and fallback | Source |
| --- | --- | --- | --- |
| Article summary and context | Active | Legacy stage profile and its ordered provider/model attempts. With revisions enabled, a pinned active Luna revision takes precedence and has one official budgeted attempt. | [Worker](../src/sempervigil/worker.py), [router](../src/sempervigil/llm/router.py) |
| Hosted article brief, applicability and ambiguous kind adjudication | Dormant | Hosted contract and scope select OpenAI models. The article caller handles local fallback where permitted. | [Hosted workflow](../src/sempervigil/article_hosted_jobs.py), [caller](../src/sempervigil/worker.py) |
| Article and CVE products and threat actors | Active | Legacy stage profiles remain the default. A qualified active revision instead pins one official Luna attempt. Missing admission dependencies skip the job. | [Worker](../src/sempervigil/worker.py), [stage lookup](../src/sempervigil/services/ai_service.py) |
| Article-to-event classification | Active | Database stage profile and ordered attempts when configured. The handler also has a no-profile branch. | [Worker](../src/sempervigil/worker.py) |
| Event web source validation | Active | Explicit validation profile takes precedence over the stage profile. Missing profile or invalid parsed output uses the deterministic validator. | [Worker](../src/sempervigil/worker.py) |
| Legacy event narrative | Active | Stage profile precedence is `event_report_llm`, `enrich_event_summary_llm`, then `summarize_article`. Each selected profile can contain fallback attempts. The summary job itself aggregates existing material and queues the report. Managed first-report events bypass this legacy narrative. | [Worker](../src/sempervigil/worker.py), [admission policy](../src/sempervigil/event_report_initial.py) |
| Legacy review/revalidation | Dormant | Explicit opt-in. Uses the profile/stage router and its configured fallback chain. | [Legacy revalidation](../src/sempervigil/legacy_event_revalidation.py) |
| Private article review and applicability | Dormant | Explicit private context profile or context stage profile, primary only. Requires an enabled official OpenAI provider, priced model, credential and monthly budget. | [Article review](../src/sempervigil/article_review_jobs.py), [applicability](../src/sempervigil/article_applicability_jobs.py), [transport](../src/sempervigil/private_review_transport.py) |
| Private event review and scoped, paired, deconstruction and support variants | Dormant | Deterministic review is available without model mode. Model mode uses the variant-specific configured profile's primary official OpenAI attempt. | [Private reviews](../src/sempervigil/event_review_jobs.py), [worker](../src/sempervigil/worker.py) |
| Event source reports V1/V2, initial and successor paths | Dormant | Separate flags and scope. Selects an enabled OpenAI-named compatible provider/model from the database. Default writer is `gpt-5.6-luna`. Writer override and V2 final editor policy can select other models. Check actual endpoint and budget on each phase before qualification. | [V1](../src/sempervigil/event_source_reports.py), [V2](../src/sempervigil/event_source_reports_v2.py), [transport](../src/sempervigil/event_report_transport.py) |
| Private or gated ledger composition, audit, repair and fact curation | Dormant | Enabled OpenAI-named compatible provider and fixed model selection. Composition/audit/curation use `gpt-5.6-luna`; repair uses `gpt-5.6-sol`. Check the configured endpoint and budget separately. | [Composition](../src/sempervigil/event_composition_jobs.py), [audit](../src/sempervigil/event_composition_audit_jobs.py), [repair](../src/sempervigil/event_composition_repair_jobs.py), [curation](../src/sempervigil/event_fact_curation_jobs.py) |
| Daily brief synthesis | Retired | Historical stage and lane names still exist. The worker returns `daily_brief_removed` before inference. | [Worker](../src/sempervigil/worker.py) |

The authenticated `GET /admin/ai/pipeline-routing`, `/profiles`, `/models` and
`/providers` readbacks under `/admin/ai` identify configured stages, ordered
attempts and enablement. Join by IDs and inspect explicit worker profile overrides
and feature flags for the non-stage paths above. The generic profile router can
use Ollama, LiteLLM-compatible, official OpenAI, Anthropic or Google depending on
configuration. Its empty compatible-provider URL defaults to official OpenAI.
Provider names alone do not establish endpoint identity. Include enqueue and
execution windows plus route-attributed inference or budget receipts in an
observed-use record. A queued job or configured profile alone is insufficient.
Manual admin provider/model/profile tests are separate operator-triggered paths.

## Extraction qualification

For each extraction route, create a revision draft with its prompt, object
schema and one official Luna attempt. Using the existing guarded app, evaluate
via `POST /api/v1/inference-config/routes/{route}/revisions/{id}/evaluate` with
`text` and `expected_items`. Use a frozen public fixture with explicit expected
metadata, including a negative case with `expected_items: []`. The receipt
returns revision ID, input SHA-256, schema validity and `qualification_passed`.
The comparison uses the worker's normalized fields and ignores item order.
Keep the frozen fixture with its receipt. The private evaluation row retains the
candidate output, schema validity, qualification result, and expected items digest.
A single matching fixture does not qualify a route for activation.

The evaluation requires a configured monthly budget and credential, limits
rendered message text to 64 KB, caps output at 2,048 tokens and provider
timeout at 120 seconds, and uses one synchronous completion with storage
disabled. Incomplete and refused responses fail. Draft evaluation does not
modify production data or the effective worker route.

Activation requires recorded positive and negative results on distinct
fixtures for that revision. Compare the results against the legacy output. The
normal extraction workers already support pinned revisions and input hashes.
Verify deployed queue admission, OpenAI egress, fail-closed budget behavior,
and rollback on the selected worker lane. Keep legacy routing as the default
through those steps. Verify provider selection and recent use for the remaining
route families before retiring provider dependencies.
