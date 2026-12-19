import './platform-workflow.css';

const sourceRoot = 'https://github.com/jasondaemon/SemperVigil/blob/main/src/sempervigil/';
const issue = 'https://github.com/jasondaemon/SemperVigil/issues';

const flow = [
  {
    id: 'acquire',
    title: 'Acquire and extract',
    main: 'Source tactics and schedules → discovery and ingestion → retained article → full-text fetch',
    decision: 'Source due and enabled? Acquisition tactic available? URL new? Fetch eligible and usable?',
    store: 'Sources and tactics, deduplicated articles, source URLs and tags. Fetch records text, HTML or extraction path, full-content status, timestamp and error.',
    failure: 'Duplicates stay deduplicated. Failed or missing text stays visible for fetch recovery and cannot supply a summary input.',
    calls: 'No model call in ordinary feed ingestion or text extraction.',
    source: 'worker.py',
  },
  {
    id: 'summary',
    title: 'Summarize and enrich',
    main: 'Retained text → render pinned input → summary and bullets → downstream jobs',
    decision: 'Check article existence, suppression and usable text. Resolve the route revision or retained profile and acquire a summary slot. Product, actor, context and event follow-ups have separate gates.',
    store: 'Article summary, model, time and error. The job input and LLM run record retain revision, digest and execution provenance. Success marks the build dirty and can enqueue metadata.',
    failure: 'Missing content holds or fails summarization. A busy summary lease can delay the job. Context automatic catch-up skips the terminal incomplete-or-refused hold until handled separately.',
    calls: 'Summary uses its resolved provider. Optional context, article product and actor enrichment, CVE enrichment and event jobs can have their own model calls.',
    source: 'worker.py',
  },
  {
    id: 'classify',
    title: 'Classify and verify',
    main: 'Successful summary → metadata extraction → incident review when needed → publication receipt',
    decision: 'Automatic metadata requires the enabled generation to match the active revision. Admission also checks summary, suppression and request deduplication. Execution rechecks revision and source, validates structured evidence, and checks the pins again before writing.',
    store: 'A candidate checkpoint preserves extraction for incident review. The publication receipt stores the source and request pins, checked metadata, dispositions and effective tags.',
    failure: 'Stale input, invalid JSON or evidence, budget denial or unsupported claims can prevent publication or suppress individual tags. A prior metered attempt is never silently replayed.',
    calls: 'One extraction attempt. A separate verifier attempt runs only when the candidate proposes incident claims.',
    source: 'services/article_metadata_production.py',
  },
  {
    id: 'project',
    title: 'Project the edition',
    main: 'Stored article and CVE data → daily JSON and current projections → validated static release',
    decision: 'Apply source and suppression checks. Include effective metadata tags only when their stored receipt matches current pins. Reader eligibility also requires a nonempty summary. CVE eligibility is separate.',
    store: 'PostgreSQL remains authoritative. The derived archive keeps day JSON files and a manifest that identifies changed inputs. The direct publisher stages a release on the site-public volume before activation.',
    failure: 'Failed rendering or release validation is recorded on the build job. A successful build does not establish cross-node visibility of the promoted release.',
    calls: 'No model call in feed serialization or static rendering.',
    source: 'builder.py',
  },
  {
    id: 'serve',
    title: 'Serve and observe',
    main: 'Active release and shared feed → CyberNews readers · PostgreSQL and receipts → Admin',
    decision: 'The publisher activates validated output. nginx serves the active release and shared feeds. The Admin workspace authenticates reads and mutations through its existing authorization.',
    store: 'Public static assets and daily JSON are derived projections. Admin reads job state, source records, route configuration, usage and provenance.',
    failure: 'Check the served homepage and feed from both web replicas after a publish. Failed releases, stale assets and readiness failures have different operational evidence.',
    calls: 'Reading the website or Admin invokes no model. An explicitly admitted Admin job can enqueue a separate inference stage.',
    source: 'release_switch.py',
  },
];

export default function PlatformWorkflow() {
  return (
    <article className="platform-workflow">
      <p>This page describes the retained pipeline source at <code>e995f9c</code> and the December 2, 2026 operating evidence.</p>
      <section aria-labelledby="flow-heading">
        <h2 id="flow-heading">Article and publication flow</h2>
        <figure className="platform-flow-diagram">
          <figcaption>Read from acquisition to serving. The illustration branch starts from an already published edition.</figcaption>
          <ol>
            {flow.map(stage => <li key={stage.id}>
              <a href={`#${stage.id}`}>{stage.title}</a>
              <span>{stage.main}</span>
            </li>)}
          </ol>
          <aside><strong>Optional illustration branch</strong><br />
            Published edition → eligible lead → metered image generation → validated image and ready marker → article card or reader
          </aside>
        </figure>
        {flow.map(stage => <section className="platform-stage" key={stage.id} id={stage.id}>
          <h3>{stage.title}</h3>
          <dl>
            <dt>Decision</dt><dd>{stage.decision}</dd>
            <dt>Writes</dt><dd>{stage.store}</dd>
            <dt>Failure and recovery</dt><dd>{stage.failure}</dd>
            <dt>Model calls</dt><dd>{stage.calls}</dd>
          </dl>
          <a href={sourceRoot + stage.source}>Read the implementation of {stage.title.toLowerCase()}</a>
        </section>)}
      </section>
      <section aria-labelledby="additional-heading">
        <h2 id="additional-heading">Parallel inputs and optional work</h2>
        <ul>
          <li><strong>CVE and KEV:</strong> scheduled synchronization writes CVE records and KEV fields. EPSS, product, actor and linked-article state remain separately inspectable. Optional model enrichment writes its own results. Daily CVE serialization joins the same edition without depending on the article summary chain.</li>
          <li><strong>Events:</strong> article evidence can feed event review and enrichment. Research, ledger, composition and public activation are separately gated. Suppressed or unapproved revisions are not public merely because an inference job completed.</li>
          <li><strong>Illustrations:</strong> a scheduler selects a published lead with summary and no ready image, subject to pause, duplicate, and capacity checks. One official image request reserves both the overall budget and image subcap. The writer validates PNG dimensions, creates the WebP and ready marker, and records the asset and article assignment. Failed or superseded work cannot publish a partial asset.</li>
        </ul>
        <p><a href={sourceRoot + 'article_illustration.py'}>Illustration handler</a> · <a href={sourceRoot + 'event_activation.py'}>Guarded event activation</a></p>
      </section>
      <section aria-labelledby="controls-heading">
        <h2 id="controls-heading">Orchestration, configuration and budget</h2>
        <dl className="platform-controls">
          <dt>Admissions and claims</dt><dd>The orchestrator takes a lease, checks due work and dirty builds, then admits jobs to configured runners. Workers claim allowed types from PostgreSQL and renew job leases. Status, attempts, availability and result or error are recorded on the job. Direct processing and launcher-based processing are supported source paths.</dd>
          <dt>Route configuration</dt><dd>Provider and model settings, prompt and schema snapshots, and active generation live in PostgreSQL. Draft evaluations and generation-checked activation or rollback have distinct audit records. A configured provider is not automatically active on every route.</dd>
          <dt>Budget and retry</dt><dd>Metered OpenAI calls reserve against the canonical UTC monthly period and ledger. Reported usage settles the charge. A definitive provider rejection releases its reservation. An uncertain response can remain reserved and needs reconciliation before another attempt. Job-level retry, per-route attempts and worker leases are separate controls.</dd>
          <dt>Public tag projection</dt><dd>A checked receipt can project supported topic labels and confirmed incident tags. Allegations remain qualified in the structured receipt. Public feed items do not carry private source passages or the full candidate receipt.</dd>
        </dl>
        <p><a href={sourceRoot + 'orchestrator.py'}>Orchestrator</a> · <a href={sourceRoot + 'runner.py'}>Runner</a> · <a href={sourceRoot + 'services/inference_config.py'}>Route revisions</a> · <a href={sourceRoot + 'openai_budget.py'}>Canonical budget</a></p>
      </section>
      <section aria-labelledby="runtime-heading">
        <h2 id="runtime-heading">Verified operating evidence and pending changes</h2>
        <ul>
          <li>December 2 receipts record the V4 summary pointer, generation-1 metadata deployment, settled real metadata backfill and automatic stage enablement. The enablement receipt predates verification of the first natural new article through the automatic stage. <a href={`${issue}#issuecomment-1609`}>Backfill receipt</a> · <a href={`${issue}#issuecomment-1610`}>Enablement receipt</a></li>
          <li>The canonical configured monthly cap was $90 at activation. Remaining spend and reservations change with live work. <a href={`${issue}#issuecomment-1610`}>Budget at enablement</a></li>
          <li>A brief public 404 followed a successful build using the reported atomic release switch. The publisher and served visibility have separate acceptance checks. <a href={`${issue}#issuecomment-1619`}>Publication recurrence</a></li>
          <li>The existing queue name <code>llm_local</code> carried hosted OpenAI work. Dedicated-worker consolidation was a separate release candidate at the cited checkpoint. <a href={`${issue}#issuecomment-1613`}>Inference consolidation status</a></li>
          <li>Actionable summary coverage and the non-cyber and empty-podcast classifier are tracked DEV changes. The publication behavior diagram describes the deployed baseline eligibility boundary. <a href="https://github.com/jasondaemon/SemperVigil/issues/36">Summary coverage</a> · <a href="https://github.com/jasondaemon/SemperVigil/issues/38">Eligibility candidate</a></li>
        </ul>
        <p>Update this page and its evidence links when a change alters a decision, a persisted record, a provider call or a publication boundary.</p>
      </section>
    </article>
  );
}
