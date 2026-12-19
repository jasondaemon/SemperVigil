import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import categoryNames from './arxivCategories.json';
import { illustrationUrl } from './illustrationUrl';
import { isUnauthorized, loginPath, readJson } from './providers';

const endpoint = '/api/v1/admin-workspace/research/arxiv';
const categoryName = (code: string) => Object.prototype.hasOwnProperty.call(categoryNames, code)
  ? (categoryNames as Record<string, string>)[code] : code;
const statuses = { metadata_only: 'Metadata only', html_ready: 'Full text ready', html_unavailable: 'Full text unavailable' };
const reviewLabels = { pending: 'Awaiting review', pass: 'Approved', hold: 'On hold',
  released: 'Released by editor', jorge_rejected: 'Rejected by Jorge' };
type Decision = {
  status: 'selected' | 'held' | 'rejected'; score?: number; reason?: string; editorial_reason?: string; overridden?: boolean;
  evidence?: { rule: string; weight: number; matches: { phrase: string; field: string }[] }[];
};
type Paper = {
  digest: string;
  paper: { version: string; title: string; authors: string[]; abstract: string; published_at: string; categories: string[] };
  status: keyof typeof statuses;
  source_format?: 'html' | 'pdf' | null;
  topics: string[];
  source_url: string;
  decision?: Decision | null;
  download_reason?: string | null;
  review_status?: keyof typeof reviewLabels | null;
};
type Listing = { available: boolean; total: number; rows: Paper[]; topics: string[]; categories: string[] };
type Draft = {
  digest: string; article_id: number | null; state: string | null; image_ready: boolean;
  featured_image?: { sha256: string; alt_text: string } | null;
  independent_review?: { verdict: 'pass' | 'hold'; reason: string } | null;
  report: { title: string; findings: Point[]; applicability: Point[]; limitations: Point[] };
};
type Point = {
  text: string;
  passage_ids: string[];
  external_sources?: { title: string; publisher: string; url: string; published_on?: string | null }[];
};
type Detail = Paper & {
  can_review?: boolean;
  passages: { id: string; section: string; text: string; source_anchor?: string }[];
  related_articles: { id: number; title: string }[];
  drafts?: Draft[];
};

async function writeResearch(path: string, method: 'PUT' | 'POST', data: unknown) {
  const session = await readJson('/auth/oidc/session') as { csrf_token?: string };
  if (!session.csrf_token) throw new Error('Session verification failed.');
  const response = await fetch(path, {
    method, credentials: 'same-origin', redirect: 'error',
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
    body: JSON.stringify(data),
  });
  if (!response.ok) throw new Error('Research update was not saved.');
}

function EditorialControls({ digest }: { digest: string }) {
  const [note, setNote] = useState('');
  const client = useQueryClient();
  const update = useMutation({
    mutationFn: (action: 'select' | 'reject' | 'reassess') => writeResearch(`${endpoint}/${encodeURIComponent(digest)}/decision`,
      'POST', { action, reason: note.trim() }),
    onSuccess: () => {
      setNote('');
      void client.invalidateQueries({ queryKey: ['arxiv-paper', digest] });
      void client.invalidateQueries({ queryKey: ['arxiv-papers'] });
    },
  });
  return <>
    <h3>Decision override</h3>
    <p>Approval selects this paper for Jorge once full text is ready. It does not approve a draft for publication.</p>
    <label>Editorial reason <input maxLength={500} value={note} onChange={event => setNote(event.target.value)} /></label>
    {([['select', 'Approve for Jorge'], ['reject', 'Reject'], ['reassess', 'Reassess']] as const).map(([action, label]) =>
      <button key={action} type="button" disabled={!note.trim() || update.isPending}
        onClick={() => update.mutate(action)}>{label}</button>)}
    {update.isError && <p role="alert">Editorial decision was not saved.</p>}
    {update.isSuccess && <p role="status">Editorial decision saved.</p>}
  </>;
}

function ResearchDrafts({ digest, drafts }: { digest: string; drafts: Draft[] }) {
  const client = useQueryClient();
  const update = useMutation({
    mutationFn: (path: string) => writeResearch(`${endpoint}/editorial/${path}`, 'POST', {}),
    onSuccess: () => { void client.invalidateQueries({ queryKey: ['arxiv-paper', digest] }); },
  });
  const sections = [['findings', 'Findings'], ['applicability', 'Applicability'], ['limitations', 'Limitations']] as const;
  return <section className="panel">
    <h2>Research drafts</h2>
    {!drafts.length && <p>No editorial drafts for this paper version.</p>}
    {drafts.map(draft => <article key={draft.digest}>
      <h3>{draft.report.title}</h3>
      {draft.independent_review && <p>
        <strong>{draft.independent_review.verdict === 'pass' ? 'Independent review passed' : 'Independent review on hold'}</strong>
        {' · '}{draft.independent_review.reason}
      </p>}
      {!draft.independent_review && draft.state !== 'approved_for_publication' && <p>Awaiting independent review</p>}
      {draft.article_id !== null && draft.featured_image && <figure style={{ marginInline: 0 }}>
        <img src={illustrationUrl(draft.article_id, draft.featured_image.sha256)}
          alt={draft.featured_image.alt_text || 'Featured illustration'}
          style={{ display: 'block', maxWidth: '100%', maxHeight: '50vh', objectFit: 'contain' }} />
        <figcaption>Featured illustration</figcaption>
      </figure>}
      {sections.map(([key, label]) => <div key={key}>
        <h4>{label}</h4>
        <ul>{draft.report[key].map((point, index) => <li key={index}>
          {point.text} {point.passage_ids.map(id => <a key={id} href={`#${id}`}>{id} </a>)}
          {point.external_sources?.map(source => <span key={source.url}>
            {' · '}<a href={source.url}>{source.title}</a> ({source.publisher}{source.published_on && `, ${source.published_on}`})
          </span>)}
        </li>)}</ul>
      </div>)}
      {draft.state === 'approved_for_publication' ? <p>Approved for site publication</p> : draft.article_id
        ? <>
          <p>{draft.image_ready ? 'Featured illustration ready' : 'Awaiting featured illustration'}</p>
          <button type="button" disabled={!draft.image_ready || update.isPending}
            onClick={() => update.mutate(`${draft.article_id}/release`)}>Release to CyberNews</button>
        </>
        : <button type="button" disabled={update.isPending}
          onClick={() => update.mutate(`${draft.digest}/stage`)}>Queue illustration</button>}
    </article>)}
    {update.isError && <p role="alert">The editorial action failed. Reload the paper and verify its current state.</p>}
    {update.isSuccess && <p role="status">Editorial action saved.</p>}
  </section>;
}

const controls = [
  ['interval_minutes', 'Discovery interval (minutes)', 30, 1440],
  ['downloads_per_day', 'Maximum full-text downloads per UTC day', 0, 50],
  ['held_at', 'Minimum held score', 1, 15],
  ['selected_at', 'Minimum selected score', 2, 16],
] as const;
type Settings = Record<typeof controls[number][0], number>;
type Configuration = Settings & {
  available: boolean; groups: [string[], string[]][]; rules_version?: string;
  rules?: { label: string; points: number; phrases: string[] }[];
};

function useDiscoveryConfiguration(open: boolean) {
  return useQuery({
    queryKey: ['arxiv-discovery-configuration'],
    queryFn: ({ signal }) => readJson(`${endpoint}/configuration`, signal) as Promise<Configuration>,
    enabled: open,
    retry: false,
  });
}

function ConfigurationPanel() {
  const path = `${endpoint}/configuration`;
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState<Partial<Settings>>({});
  const client = useQueryClient();
  const query = useDiscoveryConfiguration(open);
  const save = useMutation({
    mutationFn: (settings: Settings) => writeResearch(path, 'PUT', settings),
    onSuccess: () => { void client.invalidateQueries({ queryKey: ['arxiv-discovery-configuration'] }); },
  });
  const config = query.data;
  return <details className="panel" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>Discovery settings</summary>
    {open && query.isPending && <p role="status">Loading settings…</p>}
    {query.isError && <ReadError error={query.error} />}
    {config && (config.available ? <>
      <form onSubmit={event => {
        event.preventDefault();
        save.mutate({ ...config, ...draft });
      }}>
        {controls.map(([key, label, min, max]) => <label key={key}>{label}{' '}
          <input type="number" required min={min} max={max} value={draft[key] ?? config[key]}
            onChange={event => setDraft(prev => ({ ...prev, [key]: event.target.valueAsNumber }))} />
        </label>)}
        <button type="submit" disabled={save.isPending}>Save settings</button>
      </form>
      {save.isError && <p role="alert">Settings were not saved. The held score must be below the selected score.</p>}
      {save.isSuccess && <p role="status">Discovery settings saved.</p>}
    </> : <p>Discovery settings are unavailable for this instance.</p>)}
  </details>;
}

function SelectionCriteria() {
  const [open, setOpen] = useState(false);
  const query = useDiscoveryConfiguration(open);
  const config = query.data;
  return <details className="panel" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>Selection criteria</summary>
    {open && query.isPending && <p role="status">Loading selection criteria…</p>}
    {query.isError && <ReadError error={query.error} />}
    {config && (config.available && config.rules ? <>
      <h3>Discovery subjects</h3>
      <ul>{config.groups.map(([categories, topics]) => <li key={categories.join(',')}>
        {categories.map(categoryName).join(', ')}{topics.length ? ` · ${topics.join(', ')}` : ' · all topics'}
      </li>)}</ul>
      <h3>Editorial scoring</h3>
      <p>Rule version {config.rules_version}.</p>
      <p>The scorer checks the title and abstract. Each matching rule contributes its points once. A paper needs a cybersecurity topic match to qualify, and a matching paper with a missing abstract is held.</p>
      <ul>
        <li>Selected at {config.selected_at} points or higher.</li>
        <li>Held from {config.held_at} to {config.selected_at - 1} points.</li>
        <li>Rejected below {config.held_at} points or when no cybersecurity topic matches.</li>
      </ul>
      <dl>{config.rules.map(rule => <div key={rule.label}>
        <dt>{rule.label} ({rule.points > 0 ? '+' : ''}{rule.points})</dt>
        <dd>{rule.phrases.join(', ')}</dd>
      </div>)}</dl>
      <p>Editorial decisions can override the score. Full-text acquisition checks the paper version, license and daily limit. When the feed omits the license, the collector checks that version’s arXiv page. The standard arXiv distribution license is eligible for private editorial review.</p>
    </> : <p>Selection criteria are unavailable for this instance.</p>)}
  </details>;
}

const activityColumns = [
  ['checked', 'Checked'],
  ['collected', 'Collected'],
  ['success', 'Full-text successes'],
  ['failure', 'Full-text failures'],
  ['discovery_failures', 'Discovery failures'],
] as const;
type ActivityDay = { day: string } & Record<typeof activityColumns[number][0], number>;

function ResearchActivity() {
  const [days, setDays] = useState('7');
  const query = useQuery({
    queryKey: ['arxiv-activity', days],
    queryFn: ({ signal }) => readJson(`${endpoint}/activity?days=${days}`, signal) as
      Promise<{ available: boolean; days: ActivityDay[] }>,
    placeholderData: previous => previous,
    retry: false,
  });
  const [today] = query.data?.days ?? [];
  return <section className="panel">
    <h2>Daily intake</h2>
    {query.isPending && <p role="status">Loading intake activity…</p>}
    {query.isError && <ReadError error={query.error} />}
    {query.data && !query.data.available && <p>Intake history is unavailable for this instance.</p>}
    {today && <>
      <h3>Today · {today.day} UTC</h3>
      <dl style={{ display: 'flex', gap: '0.75rem 1.5rem', flexWrap: 'wrap' }}>
        {activityColumns.map(([key, label]) => <div key={key}>
          <dt>{label}</dt><dd style={{ margin: 0, fontWeight: 'bold', fontSize: '1.35rem' }}>{today[key]}</dd>
        </div>)}
      </dl>
      <details>
        <summary>Daily history</summary>
        <label>Period <select value={days} onChange={event => setDays(event.target.value)}>
          <option value="7">Last 7 days</option><option value="30">Last 30 days</option>
        </select></label>
        <div style={{ overflowX: 'auto' }}><table>
          <thead><tr><th scope="col">Date (UTC)</th>{activityColumns.map(([key, label]) =>
            <th key={key} scope="col">{label}</th>)}</tr></thead>
          <tbody>{query.data?.days.map(day => <tr key={day.day}><th scope="row">{day.day}</th>
            {activityColumns.map(([key]) => <td key={key}>{day[key]}</td>)}</tr>)}</tbody>
        </table></div>
        <p>Checked counts recorded collector evaluations, including repeat checks. Collected counts first stored versions, including imports.</p>
      </details>
    </>}
  </section>;
}

function ReadError({ error }: { error: unknown }) {
  return <p role="alert">{isUnauthorized(error) ? <a href={loginPath}>Sign in to read research.</a> : 'Research could not be loaded.'}</p>;
}

function PaperReader({ digest }: { digest: string }) {
  const query = useQuery({
    queryKey: ['arxiv-paper', digest],
    queryFn: ({ signal }) => readJson(`${endpoint}/${encodeURIComponent(digest)}`, signal) as Promise<Detail>,
    retry: false,
  });
  const item = query.data;
  return <div className="content-stack">
    <Link to="/research/arxiv">Back to arXiv papers</Link>
    {query.isPending && <p role="status">Loading paper…</p>}
    {query.isError && <ReadError error={query.error} />}
    {item && <>
      {item.drafts && <ResearchDrafts digest={digest} drafts={item.drafts} />}
      <section className="panel">
        <h2>{item.paper.title}</h2>
        <p>Preprint · {item.paper.version} · {item.paper.published_at.slice(0, 10) || 'Date unavailable'}</p>
        <p>{item.paper.authors.join(', ')}</p>
        <a href={item.source_url}>Read the version on arXiv</a>
        {item.paper.abstract && <><h3>Abstract</h3><p>{item.paper.abstract}</p></>}
      </section>
      <section className="panel">
        <h2>Editorial selection</h2>
        <p>{item.decision?.status ?? 'Unassessed'}{item.decision?.score !== undefined && ` · score ${item.decision.score}`}
          {item.decision?.overridden && ' · Overridden'}</p>
        {item.decision?.reason && <p>{item.decision.reason}</p>}
        {item.decision?.editorial_reason && <p>{item.decision.editorial_reason}</p>}
        {item.decision?.evidence?.length ? <ul>{item.decision.evidence.map(entry => <li key={entry.rule}>
          {entry.rule} ({entry.weight}) · {entry.matches.map(match => `${match.phrase} (${match.field})`).join(', ')}
        </li>)}</ul> : null}
        {item.can_review && <EditorialControls digest={digest} />}
      </section>
      <section className="panel">
        <h2>Related CyberNews reporting</h2>
        {item.related_articles.length ? <ul>{item.related_articles.map(article => <li key={article.id}>
          <Link to={`/content/articles/${article.id}/show`}>{article.title}</Link>
        </li>)}</ul> : <p>No CyberNews articles are linked to this snapshot yet.</p>}
      </section>
      <section className="panel">
        <h2>Extracted paper</h2>
        {item.source_format === 'pdf' && <p>Embedded PDF text · cited by page</p>}
        {item.passages.length ? item.passages.map(passage => <p key={passage.id} id={passage.id}>
          <strong>{passage.section} · {passage.id}</strong><br />{passage.text}
        </p>) : <p>{statuses[item.status]}{item.download_reason && ` · ${item.download_reason}`}. Use the arXiv link to read the source.</p>}
      </section>
    </>}
  </div>;
}

function PaperList() {
  const [q, setQ] = useState('');
  const [topic, setTopic] = useState('');
  const [category, setCategory] = useState('');
  const [status, setStatus] = useState('');
  const [decision, setDecision] = useState('');
  const [view, setView] = useState('all');
  const [pageSize, setPageSize] = useState('25');
  const [page, setPage] = useState(1);
  const params = new URLSearchParams({ q, topic, category, view, page: String(page), page_size: pageSize });
  if (status) params.set('status', status);
  if (decision) params.set('decision', decision);
  const query = useQuery({
    queryKey: ['arxiv-papers', params.toString()],
    queryFn: ({ signal }) => readJson(`${endpoint}?${params}`, signal) as Promise<Listing>,
    placeholderData: previous => previous,
    retry: false,
  });
  const filters = [
    { label: 'Topic', value: topic, set: setTopic, options: query.data?.topics.map(value => [value, value]) ?? [] },
    { label: 'arXiv category', value: category, set: setCategory, options: (query.data?.categories ?? [])
      .map(value => [value, categoryName(value)]).sort((a, b) => a[1].localeCompare(b[1])) },
    { label: 'Evidence status', value: status, set: setStatus, options: Object.entries(statuses) },
    { label: 'Editorial decision', value: decision, set: setDecision, options: [['selected', 'Selected'], ['held', 'Held'], ['rejected', 'Rejected']] },
  ];
  return <div className="content-stack">
    <ResearchActivity />
    <ConfigurationPanel />
    <div className="panel">
      <label>Paper list <select value={view} onChange={event => { setView(event.target.value); setPage(1); }}>
        <option value="all">All checked papers</option>
        <option value="retained">Retained</option>
        <option value="written_up">Written up</option>
        <option value="published" disabled>Published · available after publication tracking</option>
      </select></label>
      <label>Search papers <input type="search" maxLength={160} value={q} onChange={event => { setQ(event.target.value); setPage(1); }} /></label>
      {filters.map(filter => <label key={filter.label}> {filter.label} <select value={filter.value}
        onChange={event => { filter.set(event.target.value); setPage(1); }}>
        <option value="">All</option>
        {filter.options.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </select></label>)}
    </div>
    {query.isPending && <p role="status">Loading papers…</p>}
    {query.isError && <ReadError error={query.error} />}
    {query.data && (query.data.available ? <div className="panel">
      <p aria-live="polite">{query.data.total} matching paper versions</p>
      {query.data.rows.length > 0 && <div className="content-table compact-table research-table" role="region"
        tabIndex={0} aria-label="Research papers table scroll area"><table>
        <thead><tr><th scope="col">Paper</th><th scope="col">Version</th><th scope="col">Submitted</th><th scope="col">Categories</th><th scope="col">Evidence</th><th scope="col">Decision</th><th scope="col">Review status</th></tr></thead>
        <tbody>{query.data.rows.map(item => <tr key={item.digest}>
          <th scope="row"><Link className="record-title" title={item.paper.title} to={`/research/arxiv/${item.digest}`}>{item.paper.title}</Link></th>
          <td>{item.paper.version}</td><td>{item.paper.published_at.slice(0, 10) || 'Unavailable'}</td>
          <td>{item.paper.categories.map(code => <span className="research-category" key={code}>{categoryName(code)}</span>)}</td>
          <td>{statuses[item.status]}</td>
          <td>{item.decision?.status ?? 'Unassessed'}{item.decision?.score !== undefined && ` · ${item.decision.score}`}
            {item.decision?.overridden && ' · Override'}</td>
          <td>{item.review_status ? reviewLabels[item.review_status] : 'No review'}</td>
        </tr>)}</tbody>
      </table></div>}
      <button type="button" disabled={page === 1 || query.isFetching} onClick={() => setPage(page - 1)}>Previous</button>{' '}
      <button type="button" disabled={page * Number(pageSize) >= query.data.total || query.isFetching} onClick={() => setPage(page + 1)}>Next</button>{' '}
      <label>Papers per page <select value={pageSize} onChange={event => { setPageSize(event.target.value); setPage(1); }}>
        {['25', '50', '100'].map(size => <option key={size}>{size}</option>)}
      </select></label>
    </div> : <p>The private arXiv intake store isn’t configured for this Admin instance.</p>)}
    <SelectionCriteria />
  </div>;
}

export default function Research() {
  const { digest } = useParams();
  return digest ? <PaperReader digest={digest} /> : <PaperList />;
}
