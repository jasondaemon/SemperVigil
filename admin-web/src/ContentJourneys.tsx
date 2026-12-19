import { useContext, type FormEvent } from 'react';
import { Alert, Button, Paper, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { DataProviderContext } from 'ra-core';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import {
  activityLabels, componentLabels, contentFilters, contentResources, stateLabels,
  type ContentRecord, type ListResource,
} from './contentModel';
import { isForbidden, isNotFound, isUnauthorized, loginPath, type WorkspaceDataProvider } from './providers';

import { ListPagination, pageSizes } from './ListPagination';
import { compactTimestamp } from './compactTimestamp';

const maxPage = 2 ** 31 - 1;

function LoadError({ error, retry, subject }: { error: unknown; retry: () => void; subject: string }) {
  if (isUnauthorized(error)) {
    return (
      <Alert severity="info" action={<Button href={loginPath} color="inherit">Sign in</Button>}>
        Sign in to view {subject}.
      </Alert>
    );
  }
  if (isForbidden(error)) {
    return <Alert severity="warning">Your account does not have access to {subject}.</Alert>;
  }
  return (
    <Alert severity="error" action={<Button color="inherit" onClick={retry}>Retry</Button>}>
      Could not load {subject}.
    </Alert>
  );
}

function valueText(value: unknown) {
  return typeof value === 'string' || typeof value === 'number' ? value : '—';
}

function ComponentStatuses({ resource, record, detail = false }: {
  resource: ListResource; record: ContentRecord; detail?: boolean;
}) {
  return (
    <dl className="component-statuses">
      {contentResources[resource].components.map(name => {
        const status = record.components[name];
        const activity = status?.activity;
        return (
          <div key={name}>
            <dt>{componentLabels[name]}</dt>
            <dd>
              {status && Object.hasOwn(stateLabels, status.state) ? stateLabels[status.state] : 'Unknown'}
              {typeof status?.error_kind === 'string' && <> ({status.error_kind.replaceAll('_', ' ')})</>}
              {!detail && status?.state === 'error' && status.has_result && <div>Result stored</div>}
              {status?.freshness === 'fetch_marked_stale' && <div>Fetch marked stale</div>}
              {status?.applicability === 'requires_fetched_text' && <div>Inapplicable until text is fetched</div>}
              {activity && Object.hasOwn(activityLabels, activity.state) && (
                <div>
                  {activityLabels[activity.state]}
                  {activity.error_kind && <> ({activity.error_kind.replaceAll('_', ' ')})</>}
                  {detail && activity.recorded_at && <> · {activity.recorded_at}</>}
                </div>
              )}
              {detail && status && (
                <div className="status-metadata">
                  {status.has_result ? 'Result stored' : 'No result stored'}
                  {typeof status.recorded_at === 'string' && <> · {status.recorded_at}</>}
                  {typeof status.model === 'string' && <> · {status.model}</>}
                </div>
              )}
            </dd>
          </div>
        );
      })}
    </dl>
  );
}

function Filters({ resource, filters, apply }: {
  resource: ListResource; filters: URLSearchParams; apply: (params: URLSearchParams) => void;
}) {
  const config = contentResources[resource];
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    const params = new URLSearchParams();
    for (const [key, value] of values) params.set(key, String(value));
    const [component, state] = params.get('status')?.split(':') ?? [];
    if (component && state) {
      params.set('component', component);
      params.set('state', state);
    }
    apply(contentFilters(resource, params));
  }

  return (
    <form className="content-filters" onSubmit={submit}>
      <label>{config.search}
        <input name="query" type="search" maxLength={160} defaultValue={filters.get('query') ?? ''} />
      </label>
      {Object.entries(config.facets).map(([key, label]) => (
        <label key={key}>{label}
          <input name={key} maxLength={100} defaultValue={filters.get(key) ?? ''} />
        </label>
      ))}
      {resource === 'articles' && <label>Summary coverage
        <select name="summary_scope" defaultValue={filters.get('summary_scope') ?? ''}>
          <option value="">All articles</option>
          <option value="actionable">Actionable missing</option>
          <option value="historical">Historical or excluded missing</option>
          <option value="all">All missing</option>
        </select>
      </label>}
      {resource === 'articles' && <label>Publication suppression
        <select name="visibility_filter" defaultValue={filters.get('visibility_filter') ?? ''}>
          <option value="">All articles</option><option value="active">Not suppressed</option>
          <option value="suppressed">Suppressed</option>
        </select>
      </label>}
      {resource === 'cves' && <label>CISA KEV
        <select name="kev" defaultValue={filters.get('kev') ?? ''}>
          <option value="">Any KEV status</option><option value="listed">Listed</option>
          <option value="not_listed">Checked, not listed</option><option value="unchecked">Not checked</option>
        </select>
      </label>}
      <label>Component status
        <select name="status" defaultValue={filters.has('component') ? `${filters.get('component')}:${filters.get('state')}` : ''}>
          <option value="">All statuses</option>
          {config.components.map(name => (
            <optgroup key={name} label={componentLabels[name]}>
              {Object.entries(stateLabels).map(([state, label]) => (
                <option key={state} value={`${name}:${state}`}>{componentLabels[name]}: {label}</option>
              ))}
            </optgroup>
          ))}
        </select>
      </label>
      <Button type="submit" variant="contained">Apply filters</Button>
      <Button type="reset" onClick={() => apply(new URLSearchParams())}>Clear filters</Button>
    </form>
  );
}

export function ContentList({ resource }: { resource: ListResource }) {
  const provider = useContext(DataProviderContext) as WorkspaceDataProvider;
  const [params, setParams] = useSearchParams();
  const filters = contentFilters(resource, params);
  const page = Number(params.get('page') ?? 1);
  const currentPage = Number.isSafeInteger(page) && page >= 1 && page <= maxPage ? page : 1;
  const config = contentResources[resource];
  const requestedSize = pageSizes.find(size => size === Number(params.get('page_size')));
  const pageSize = requestedSize ?? 25;
  const columns = Object.entries(config.columns);
  const list = useQuery({
    queryKey: ['content', resource, 'list', filters.toString(), currentPage, pageSize],
    queryFn: ({ signal }) => provider.getList<ContentRecord>(resource, {
      pagination: { page: currentPage, perPage: pageSize },
      filter: Object.fromEntries(filters),
      signal,
    }),
    retry: false,
  });
  const total = list.data?.total ?? 0;
  function navigate(target: URLSearchParams, next = 1, size = pageSize) {
    if (size !== 25) target.set('page_size', String(size));
    if (next > 1) target.set('page', String(next));
    setParams(target);
  }

  return (
    <>
      <Filters key={`${resource}:${params}`} resource={resource} filters={filters} apply={navigate} />
      {list.isPending && <Typography role="status">Loading {config.title}…</Typography>}
      {list.isError && <LoadError error={list.error} retry={() => void list.refetch()} subject={config.title} />}
      {list.isSuccess && (
        <>
          {list.data.data.length === 0 ? (
            <Typography>No {resource === 'cves' ? config.title : resource} found on this page.</Typography>
          ) : (
            <Paper variant="outlined" className="content-table compact-table"
              tabIndex={0} role="region" aria-label={`${config.title} table scroll area`}>
              <table aria-label={config.title}>
                <thead>
                  <tr>
                    <th scope="col">{resource === 'cves' ? 'CVE ID' : 'Title'}</th>
                    {columns.map(([key, label]) => <th key={key} scope="col">{label}</th>)}
                    <th scope="col">Components</th>
                  </tr>
                </thead>
                <tbody>
                  {list.data.data.map(record => (
                    <tr key={record.id}>
                      <th scope="row">
                        <Link to={{ pathname: `${encodeURIComponent(record.id)}/show`, search: params.toString() }}>
                          <span className="record-title" title={String(record.title || record.id)}>{record.title || record.id}</span>
                        </Link>
                      </th>
                      {columns.map(([key]) => <td key={key}>{
                        resource === 'articles' && (key === 'published_at' || key === 'ingested_at')
                          ? compactTimestamp(record[key]) : valueText(record[key])
                      }</td>)}
                      <td><ComponentStatuses resource={resource} record={record} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </Paper>
          )}
          <ListPagination page={currentPage} size={pageSize} total={total}
            onPage={next => navigate(new URLSearchParams(filters), next)}
            onSize={size => navigate(new URLSearchParams(filters), 1, size)} />
        </>
      )}
    </>
  );
}

function EventCuration({ id }: { id: string }) {
  const provider = useContext(DataProviderContext) as WorkspaceDataProvider;
  const curation = useQuery({
    queryKey: ['content', 'events', 'curation', id],
    queryFn: ({ signal }) => provider.getCuration(id, signal),
    retry: false,
  });
  const data = curation.data;
  return (
    <Paper component="section" variant="outlined" className="panel" aria-labelledby="curation-heading">
      <Typography id="curation-heading" variant="h2">Curation</Typography>
      {curation.isPending && <Typography role="status">Loading curation…</Typography>}
      {curation.isError && <LoadError error={curation.error} retry={() => void curation.refetch()} subject="curation" />}
      {curation.isSuccess && data && (
        <>
          <p>{data.managed ? 'Managed curation' : 'No managed curation'}</p>
          <Metadata record={data} fields={{
            next_step: 'Next step', ledger_id: 'Ledger ID',
            public_revision_id: 'Public revision', public_updated_at: 'Public revision updated',
          }} />
          {([
            ['latest_research', 'Latest research', { job_id: 'Job ID', status: 'Status', requested_at: 'Requested', finished_at: 'Finished' }],
            ['latest_ledger', 'Latest ledger', { revision_id: 'Revision ID', status: 'Status', created_at: 'Created' }],
            ['latest_composition', 'Latest composition', { composition_id: 'Composition ID', status: 'Status', created_at: 'Created' }],
            ['pending_counts', 'Pending counts', null],
          ] as const).map(([key, label, fields]) => {
            const entry = data[key];
            if (!entry || typeof entry !== 'object') return null;
            const record = entry as Record<string, unknown>;
            return (
              <section key={key}>
                <h3>{label}</h3>
                <Metadata record={record} fields={fields ?? Object.fromEntries(Object.keys(record).map(name => [name, name.replaceAll('_', ' ')]))} />
              </section>
            );
          })}
          <h3>Sources</h3>
          {data.sources.length === 0 && <p>No curation sources recorded.</p>}
          {data.sources.length > 0 && (
            <ul>
              {data.sources.map(source => (
                <li key={String(source.article_id)}>
                  <Link to={`/content/articles/${encodeURIComponent(String(source.article_id))}/show`}>{valueText(source.title)}</Link>
                  <Metadata record={source} fields={{
                    source_id: 'Source ID', evidence_revision_id: 'Evidence revision', evidence_status: 'Evidence status',
                    candidate_id: 'Candidate ID', candidate_status: 'Candidate status',
                    ledger_revision_id: 'Ledger revision', ledger_status: 'Ledger status', next_step: 'Next step',
                  }} />
                </li>
              ))}
            </ul>
          )}
          {data.sources_truncated === true && <p>The server limited the source list.</p>}
        </>
      )}
    </Paper>
  );
}

function Metadata({ record, fields }: { record: Record<string, unknown>; fields: Record<string, string> }) {
  return (
    <dl className="component-statuses">
      {Object.entries(fields).map(([key, label]) => (
        <div key={key}><dt>{label}</dt><dd>{label.endsWith(' (ET)') ? compactTimestamp(record[key]) : valueText(record[key])}</dd></div>
      ))}
    </dl>
  );
}

export function ContentDetail({ resource }: { resource: ListResource }) {
  const { id = '' } = useParams();
  const [params] = useSearchParams();
  const provider = useContext(DataProviderContext) as WorkspaceDataProvider;
  const config = contentResources[resource];
  const detail = useQuery({
    queryKey: ['content', resource, 'detail', id],
    queryFn: ({ signal }) => provider.getOne<ContentRecord>(resource, { id, signal }),
    retry: false,
  });
  return (
    <div className="content-detail">
      <Link to={{ pathname: `/content/${resource}`, search: params.toString() }}>Back to {config.title}</Link>
      {detail.isPending && <Typography role="status">Loading record…</Typography>}
      {detail.isError && (isNotFound(detail.error)
        ? <Alert severity="info">Record not found.</Alert>
        : <LoadError error={detail.error} retry={() => void detail.refetch()} subject="this record" />)}
      {detail.isSuccess && (
        <>
          <Paper component="section" variant="outlined" className="panel">
            <Typography variant="h2">{detail.data.data.title || detail.data.data.id}</Typography>
            <Metadata record={detail.data.data} fields={config.columns} />
            {resource === 'articles' && <ArticleMetadata record={detail.data.data} />}
            <StoredContent record={detail.data.data} resource={resource} />
            <Typography component="h3" variant="h2">Components</Typography>
            <ComponentStatuses resource={resource} record={detail.data.data} detail />
          </Paper>
          {resource === 'events' && <EventCuration id={id} />}
        </>
      )}
    </div>
  );
}

const publicationReasons = {
  empty_podcast: 'Podcast entry without substantive text',
  non_cyber_section: 'Off-topic headline corroborated by the source URL',
  manually_suppressed: 'Manually suppressed',
  source_not_public: 'Source reserved for internal use',
  missing_summary: 'Waiting for a stored summary',
} as const;

function ArticleMetadata({ record }: { record: ContentRecord }) {
  const tagsText = (value: unknown) => Array.isArray(value)
    ? value.filter(tag => typeof tag === 'string').join(', ') || 'None'
    : 'Unavailable';
  const reason = typeof record.publication_reason === 'string' && Object.hasOwn(publicationReasons, record.publication_reason)
    ? publicationReasons[record.publication_reason as keyof typeof publicationReasons] : null;
  const classification = record.verified_classification as Record<string, unknown> | null | undefined;
  const original = typeof record.original_url === 'string' && /^https?:\/\//i.test(record.original_url)
    ? record.original_url : null;
  return (
    <>
      <Typography component="h3" variant="h2">Article metadata</Typography>
      <dl className="component-statuses">
        <div><dt>Stored tags</dt><dd>{tagsText(record.tags)}</dd></div>
        <div><dt>Verified public tags</dt><dd>{tagsText(record.verified_public_tags)}</dd></div>
        {classification && <><div><dt>Story kinds</dt><dd>{tagsText(classification.kinds)}</dd></div>
          <div><dt>Incidents</dt><dd>{tagsText(classification.incidents)}</dd></div>
          <div><dt>Jurisdictions</dt><dd>{tagsText(classification.jurisdictions)}</dd></div>
          <div><dt>Organizations</dt><dd>{tagsText(classification.organizations)}</dd></div>
          <div><dt>Products</dt><dd>{tagsText(classification.products)}</dd></div>
          <div><dt>Referenced CVEs</dt><dd>{tagsText(classification.cves)}</dd></div></>}
        {reason && <div><dt>Publication reason</dt><dd>{reason}</dd></div>}
        <div><dt>Publication suppression</dt><dd>{record.suppressed === true ? 'Suppressed' : 'Not suppressed'}</dd></div>
        <div><dt>Fetched text</dt><dd>{record.has_fetched_text === true ? 'Stored' : 'None stored'}</dd></div>
        <div><dt>Original publisher</dt><dd>{original ? <a href={original}>Open original article</a> : 'Unavailable'}</dd></div>
      </dl>
    </>
  );
}

function StoredContent({ record, resource }: { record: ContentRecord; resource: ListResource }) {
  const prose = resource === 'cves' ? record.description : record.summary;
  const bullets = resource === 'articles' && Array.isArray(record.summary_bullets)
    ? record.summary_bullets.filter((bullet): bullet is string => typeof bullet === 'string' && Boolean(bullet.trim()))
    : [];
  const text = typeof prose === 'string' ? prose.trim() : '';
  if (!text && !bullets.length) return null;
  return (
    <>
      <Typography component="h3" variant="h2">{resource === 'cves' ? 'Description' : 'Summary'}</Typography>
      {text && <Typography sx={{ whiteSpace: 'pre-line', overflowWrap: 'anywhere' }}>{text}</Typography>}
      {bullets.length > 0 && (
        <ul>{bullets.map((bullet, index) => <li key={index}>{bullet}</li>)}</ul>
      )}
    </>
  );
}
