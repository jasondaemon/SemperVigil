import { type FormEvent, type ReactNode, useState } from 'react';
import { Alert, Button, Paper, Table, TableBody, TableCell, TableHead, TableRow, Typography } from '@mui/material';
import { useMutation, useQuery } from '@tanstack/react-query';
import { Link, useLocation, useParams, useSearchParams } from 'react-router-dom';
import { isForbidden, isNotFound, isUnauthorized, loginPath, readJson } from './providers';

const api = '/api/v1/admin-workspace/breaches';
const base = '/breaches';
const pageSize = 25;
const filters = ['source', 'q', 'breach_from', 'breach_to', 'date_from', 'date_to', 'extraction_status'] as const;
const extractionStatuses = [
  'pending', 'text_ready', 'partial_text', 'ocr_needed', 'unsupported', 'transient_failure', 'terminal_failure',
  'fetch_failed', 'extract_failed', 'text_truncated', 'not_applicable',
];

type Item = Record<string, unknown>;
type Page = { items: Item[]; total: number };

function asItem(value: unknown): Item {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) return value as Item;
  throw new Error('Unexpected breach record');
}

function useBreachQuery<T>(path: string, parse: (value: unknown) => T) {
  return useQuery({
    queryKey: ['admin-workspace', 'breaches', path],
    queryFn: async ({ signal }) => parse(await readJson(api + path, signal)),
    retry: false,
  });
}

function parsePage(value: unknown): Page {
  const row = asItem(value);
  if (!Array.isArray(row.items) || typeof row.total !== 'number' || !Number.isSafeInteger(row.total) || row.total < 0) {
    throw new Error('Unexpected breach page');
  }
  return { items: row.items.map(asItem), total: row.total };
}

function show(value: unknown): string {
  return typeof value === 'string' || typeof value === 'number' ? String(value) : '—';
}

function breachDates(value: unknown): string {
  if (!Array.isArray(value) || value.length === 0) return '—';
  return value.map(asItem).map(span => span.from_date === span.through_date
    ? show(span.from_date) : `${show(span.from_date)}–${show(span.through_date)}`).join(', ');
}

function reportTitle(notice: Item): string {
  return show(notice.title ?? notice.organization ?? notice.authority_record_key);
}

function id(value: unknown): string {
  return typeof value === 'string' || typeof value === 'number' ? encodeURIComponent(String(value)) : '';
}

function Reference({ value, children }: { value: unknown; children: ReactNode }) {
  if (typeof value !== 'string') return null;
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return null;
  }
  if (url.protocol !== 'https:' || url.username || url.password) return null;
  return <a href={url.href} target="_blank" rel="noopener noreferrer">{children}</a>;
}

function LoadError({ error, retry }: { error: unknown; retry: () => void }) {
  if (isUnauthorized(error)) {
    return <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view Breaches.</Alert>;
  }
  if (isForbidden(error)) return <Alert severity="warning">Your account does not have access to Breaches.</Alert>;
  if (isNotFound(error)) return <Alert severity="warning">This breach record is unavailable.</Alert>;
  return <Alert severity="error" action={<Button onClick={retry}>Retry</Button>}>Breach data could not be loaded.</Alert>;
}

function CompactTable({ heading, columns, children }: {
  heading: string; columns: string[]; children: ReactNode;
}) {
  return (
    <Table size="small" aria-label={heading}>
      <TableHead><TableRow>{columns.map(column => <TableCell key={column}>{column}</TableCell>)}</TableRow></TableHead>
      <TableBody>{children}</TableBody>
    </Table>
  );
}

function paginateValue(value: string | null, size = pageSize): number {
  const page = Number(value);
  return Number.isSafeInteger(page) && page > 0 && page * size <= 100_000 ? page : 0;
}

function Pagination({ page, data, change, size = pageSize }: {
  page: number; data: Page; change: (page: number) => void; size?: number;
}) {
  const start = page * size;
  return (
    <div>
      <Button onClick={() => change(page - 1)} disabled={page === 0}>Previous</Button>
      <Button onClick={() => change(page + 1)} disabled={start + size >= data.total || start + size > 100_000}>Next</Button>
      <span aria-live="polite">
        {data.items.length ? `${start + 1}–${start + data.items.length} of ${data.total}` : `0 shown of ${data.total}`}
      </span>
    </div>
  );
}

function SourceTable({ sourceFilter }: { sourceFilter: (source: string) => void }) {
  const [params, setParams] = useSearchParams();
  const page = paginateValue(params.get('sources_page'));
  const query = useBreachQuery(`/sources?limit=${pageSize}&offset=${page * pageSize}`, parsePage);
  return (
    <Paper component="section" variant="outlined" className="panel content-table" sx={{ overflowX: 'auto', mb: 2 }}>
      <Typography component="h2" variant="h2" mb={1.5}>Source coverage</Typography>
      {query.isPending && <Typography role="status">Loading breach sources…</Typography>}
      {query.isError && <LoadError error={query.error} retry={() => void query.refetch()} />}
      {query.data && (
        <>
          {query.data.items.length === 0 ? <p>No sources on this page.</p> : (
            <CompactTable heading="Breach sources" columns={['Source', 'Jurisdiction', 'Collection', 'Availability', 'Collection health', 'Notices', 'Documents', 'OCR needed']}>
              {query.data.items.map(source => {
                const sourceId = show(source.id ?? source.source_id);
                const check = source.last_check && typeof source.last_check === 'object' ? asItem(source.last_check) : null;
                const counts = source.extraction_counts && typeof source.extraction_counts === 'object' ? asItem(source.extraction_counts) : null;
                return (
                  <TableRow key={sourceId}>
                    <TableCell component="th" scope="row">
                      <strong>{show(source.name ?? source.authority)}</strong>
                      {source.authority != null && source.authority !== source.name && <div>{show(source.authority)}</div>}
                      <div><Reference value={source.url}>Authority source</Reference></div>
                      {Array.isArray(source.evidence) && source.evidence.length > 0 && (
                        <details>
                          <summary>Coverage evidence</summary>
                          <ul>{source.evidence.map((item, index) => {
                            const link = asItem(item);
                            return <li key={index}><Reference value={link.url}>{show(link.label)}</Reference></li>;
                          })}</ul>
                        </details>
                      )}
                      <Button size="small" onClick={() => sourceFilter(sourceId)}>Filter notices by {sourceId}</Button>
                    </TableCell>
                    <TableCell>{show(source.jurisdiction)}</TableCell>
                    <TableCell>{source.enabled === true ? 'Enabled' : source.enabled === false ? 'Disabled' : 'Unknown'}
                      {source.method != null && <div>{show(source.method)}</div>}</TableCell>
                    <TableCell>{show(source.availability)}
                      {typeof (source.availability_note ?? source.notes) === 'string' && <div>{show(source.availability_note ?? source.notes)}</div>}
                    </TableCell>
                    <TableCell>{show(check?.status ?? source.last_check ?? "No recorded check")}
                      {check && <div>{show(check.finished_at ?? check.started_at)}</div>}
                      {source.last_success_at != null && <div>Last success {show(source.last_success_at)}</div>}
                      {source.next_due_at != null && <div>Next due {show(source.next_due_at)}</div>}
                      {check && <details>
                        <summary>Check details</summary>
                        <RecordFields fields={{
                          rows_seen: check.rows_seen, new_count: check.new_count, changed_count: check.changed_count,
                          http_status: check.http_status, error: check.error, summary: check.summary,
                        }} />
                      </details>}
                    </TableCell>
                    <TableCell>{show(source.notice_count)}</TableCell>
                    <TableCell>{show(source.document_count)}</TableCell>
                    <TableCell>{show(source.ocr_needed_count ?? counts?.ocr_needed)}
                      {counts && Object.keys(counts).length > 0 && <details>
                        <summary>Extraction counts</summary>
                        <RecordFields fields={counts} />
                      </details>}
                    </TableCell>
                  </TableRow>
                );
              })}
            </CompactTable>
          )}
          <Pagination page={page} data={query.data} change={next => setParams(current => {
            const updated = new URLSearchParams(current);
            updated.set('sources_page', String(next));
            return updated;
          })} />
        </>
      )}
    </Paper>
  );
}

export default function Breaches() {
  const [params, setParams] = useSearchParams();
  const page = paginateValue(params.get('page'));
  const noticeParams = new URLSearchParams({ limit: String(pageSize), offset: String(page * pageSize) });
  for (const name of filters) {
    const value = params.get(name);
    if (value) noticeParams.set(name, value);
  }
  const query = useBreachQuery(`/notices?${noticeParams}`, parsePage);
  const updateSource = (source: string) => setParams(current => {
    const next = new URLSearchParams(current);
    next.set('source', source);
    next.delete('page');
    return next;
  });

  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const submitted = new FormData(event.currentTarget);
    const next = new URLSearchParams(params);
    for (const name of filters) {
      const value = String(submitted.get(name) ?? '').trim();
      if (value) next.set(name, value);
      else next.delete(name);
    }
    next.delete('page');
    setParams(next);
  }

  const extraction = params.get('extraction_status') ?? '';
  return (
    <>
      <Paper component="section" variant="outlined" className="panel">
        <Typography component="h2" variant="h2">Breach reports</Typography>
        <form key={filters.map(name => params.get(name)).join('\u001f')} onSubmit={apply} className="content-filters">
          <label>Source ID<input name="source" maxLength={160} defaultValue={params.get('source') ?? ''} /></label>
          <label>Name or title<input name="q" type="search" maxLength={160} defaultValue={params.get('q') ?? ''} /></label>
          <label>Breach from<input name="breach_from" type="date" defaultValue={params.get('breach_from') ?? ''} /></label>
          <label>Breach through<input name="breach_to" type="date" defaultValue={params.get('breach_to') ?? ''} /></label>
          <label>Reported from<input name="date_from" type="date" defaultValue={params.get('date_from') ?? ''} /></label>
          <label>Reported through<input name="date_to" type="date" defaultValue={params.get('date_to') ?? ''} /></label>
          <label>Extraction status<select name="extraction_status" defaultValue={extraction}>
            <option value="">All statuses</option>
            {extraction && !extractionStatuses.includes(extraction) && <option value={extraction}>{extraction}</option>}
            {extractionStatuses.map(status => <option key={status} value={status}>{status.replaceAll('_', ' ')}</option>)}
          </select></label>
          <Button type="submit">Apply filters</Button>
        </form>
        {query.isPending && <Typography role="status">Loading breach notices…</Typography>}
        {query.isError && <LoadError error={query.error} retry={() => void query.refetch()} />}
        {query.data && (
          <>
            {query.data.items.length === 0 ? <p>No breach reports match these filters.</p> : (
              <Paper variant="outlined" className="content-table compact-table"
                tabIndex={0} role="region" aria-label="Breach reports table scroll area">
                <CompactTable heading="Breach reports" columns={['Name / title', 'Source', 'Breach date', 'Reported date', 'Extraction']}>
                  {query.data.items.map(notice => {
                    const title = reportTitle(notice);
                    const dates = breachDates(notice.breach_dates);
                    return (
                      <TableRow key={show(notice.id)}>
                        <TableCell component="th" scope="row">
                          <Link to={{ pathname: `${base}/notices/${id(notice.id)}`, search: params.toString() }}>
                            <span className="record-title" title={title}>{title}</span>
                          </Link>
                        </TableCell>
                        <TableCell>{show(notice.source_id)}</TableCell>
                        <TableCell><span className="record-title" title={dates}>{dates}</span></TableCell>
                        <TableCell>{show(notice.reported_date)}</TableCell>
                        <TableCell>{show(notice.extraction_status).replaceAll('_', ' ')}</TableCell>
                      </TableRow>
                    );
                  })}
                </CompactTable>
              </Paper>
            )}
            <Pagination page={page} data={query.data} change={next => setParams(current => {
              const updated = new URLSearchParams(current);
              updated.set('page', String(next));
              return updated;
            })} />
          </>
        )}
      </Paper>
      <SourceTable sourceFilter={updateSource} />
    </>
  );
}

function RecordFields({ fields }: { fields: Item }) {
  return (
    <dl>
      {Object.entries(fields).map(([name, value]) => (
        <div key={name}>
          <dt><strong>{name.replaceAll('_', ' ')}</strong></dt>
          <dd style={{ marginLeft: 0, whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>
            {typeof value === 'object' && value !== null ? JSON.stringify(value, null, 2) : show(value)}
          </dd>
        </div>
      ))}
    </dl>
  );
}

async function requestEvent(noticeId: string, observationId: number, reason: string) {
  const session = asItem(await readJson('/auth/oidc/session'));
  if (typeof session.csrf_token !== 'string') throw new Error('Session verification failed.');
  const response = await fetch(`${api}/notices/${noticeId}/event-request`, {
    method: 'POST', credentials: 'same-origin', redirect: 'error',
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
    body: JSON.stringify({ observation_id: observationId, reason }),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new Error(typeof error?.detail === 'string' ? error.detail : 'The Event request could not be saved.');
  }
}

function EventReview({ review, noticeId, refresh }: { review: Item; noticeId: string; refresh: () => void }) {
  const [reason, setReason] = useState('');
  const request = useMutation({
    mutationFn: (observationId: number) => requestEvent(noticeId, observationId, reason.trim()),
    onSuccess: refresh,
  });
  const items = Array.isArray(review.items) ? review.items.map(asItem) : [];
  const labels: Record<string, string> = { candidate: 'Advanced', hold: 'Held', reject: 'Declined' };
  const observation = review.observation_id;
  return (
    <section aria-label="Event review">
      <Typography component="h3" variant="subtitle1">Event review</Typography>
      {items.length === 0 && <p>Jorge has yet to assess this filing.</p>}
      {items.map(item => (
        <div key={String(item.sequence)}>
          <p><strong>{typeof item.decision === 'string' ? labels[item.decision] : 'Queued for Jorge'}</strong>
            {item.current === false && ' · Earlier filing revision'}
            {typeof item.assessed_at === 'string' && ` · ${new Date(item.assessed_at).toLocaleString()}`}
          </p>
          {typeof item.rationale === 'string' && <p>{item.rationale}</p>}
          {typeof item.owner_reason === 'string' && <p>Editor request · {item.owner_reason}</p>}
          {typeof item.event_slug === 'string' && <p>Linked Event · {item.event_slug}</p>}
        </div>
      ))}
      {review.can_advance === true && typeof observation === 'number' && !request.isSuccess && (
        <form onSubmit={event => { event.preventDefault(); if (reason.trim()) request.mutate(observation); }}>
          <label>Reason to advance
            <textarea required maxLength={2000} value={reason} onChange={event => setReason(event.target.value)} />
          </label>
          <Button type="submit" disabled={!reason.trim() || request.isPending}>Request Event report</Button>
        </form>
      )}
      {request.isSuccess && <p role="status">Event report requested. Jorge will see it in the Events queue.</p>}
      {request.error && <Alert severity="error">{request.error.message}</Alert>}
    </section>
  );
}

export function BreachNotice() {
  const { noticeId } = useParams();
  const { search } = useLocation();
  const query = useBreachQuery(`/notices/${id(noticeId)}`, asItem);
  const row = query.data;
  const summary = asItem(row?.breach_summary ?? {});
  const summaryStatuses: Record<string, string> = {
    ready: 'Ready', pending: 'Pending', failed: 'Failed', facts_only: 'Filing facts only',
  };
  return (
    <>
      <p><Link to={{ pathname: base, search }}>Back to Breaches</Link></p>
      {query.isPending && <Typography role="status">Loading notice…</Typography>}
      {query.isError && <LoadError error={query.error} retry={() => void query.refetch()} />}
      {row && (
        <Paper variant="outlined" className="panel">
          <Typography component="h2" variant="h2">{reportTitle(row)}</Typography>
          <Reference value={row.detail_url}>Official notice</Reference>
          {row.event_review != null && (
            <EventReview key={id(noticeId)} review={asItem(row.event_review)} noticeId={id(noticeId)}
              refresh={() => void query.refetch()} />
          )}
          {typeof summary.status === 'string' && (
            <section aria-label="Filing summary">
              <Typography component="h3" variant="subtitle1">Filing summary</Typography>
              {typeof summary.summary === 'string' && <p>{summary.summary}</p>}
              <p>{summaryStatuses[summary.status] ?? 'Unavailable'}</p>
            </section>
          )}
          <RecordFields fields={{
            source: row.source_id, authority_record_key: row.authority_record_key, organization_role: row.organization_role,
            breach_date: breachDates(row.breach_dates), reported_date: row.reported_date, date_kind: row.date_kind, extraction_status: row.extraction_status,
            first_seen_at: row.first_seen_at, last_seen_at: row.last_seen_at,
          }} />
          {Array.isArray(row.facts) && row.facts.length > 0 && (
            <details>
              <summary>Reported facts</summary>
              <RecordFields fields={Object.fromEntries(row.facts.map(asItem).map(fact => [
                `${show(fact.field)}${typeof fact.scope === 'string' ? ` (${fact.scope})` : ''}`,
                Array.isArray(fact.value) ? fact.value.join(', ') : fact.value,
              ]))} />
            </details>
          )}
          <Typography component="h2" variant="h2" mt={2}>Retained documents ({show(row.document_total)})</Typography>
          {Array.isArray(row.documents) && row.documents.length === 0 && <p>No retained attachments for this report.</p>}
          {Array.isArray(row.documents) && row.documents.map((value, index) => {
            const document = asItem(value);
            const documentId = id(document.id ?? document.document_id);
            return <details key={documentId} open={index === 0}>
              <summary>{show(document.role).replaceAll('_', ' ')} · {show(document.extraction_status).replaceAll('_', ' ')}</summary>
              <p style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>
                {typeof document.text_preview === 'string' && document.text_preview
                  ? document.text_preview : 'No embedded text preview available.'}
              </p>
              <p><Link to={{ pathname: `${base}/notices/${id(noticeId)}/documents/${documentId}`, search }}>
                Read extracted pages and download PDF
              </Link></p>
            </details>;
          })}
          <Typography component="h2" variant="h2" mt={2}>Recent source observations ({show(row.observation_total)})</Typography>
          {Array.isArray(row.observations) && row.observations.map((value, index) => {
            const { response_url, ...fields } = asItem(value);
            return (
              <details key={id(fields.id) || index}>
                <summary>{show(fields.observed_at ?? fields.id)}</summary>
                <Reference value={response_url}>Authority response</Reference>
                <RecordFields fields={fields} />
              </details>
            );
          })}
        </Paper>
      )}
    </>
  );
}

export function BreachDocument() {
  const { noticeId, documentId } = useParams();
  const [params, setParams] = useSearchParams();
  const size = 5;
  const pageIndex = paginateValue(params.get('text_page'), size);
  const query = useBreachQuery(`/documents/${id(documentId)}?page_limit=${size}&page_offset=${pageIndex * size}`, asItem);
  const noticeParams = new URLSearchParams(params);
  noticeParams.delete('text_page');
  const row = query.data;
  return (
    <>
      <p><Link to={{ pathname: `${base}/notices/${id(noticeId)}`, search: noticeParams.toString() }}>Back to report</Link></p>
      {query.isPending && <Typography role="status">Loading document…</Typography>}
      {query.isError && <LoadError error={query.error} retry={() => void query.refetch()} />}
      {row && (
        <Paper variant="outlined" className="panel">
          <Reference value={row.response_url ?? row.url}>
            {row.media_type === 'application/pdf' ? 'Official PDF reference' : 'Official document reference'} (opens in a new tab)
          </Reference>
          {(row.media_type === 'application/pdf' || row.media_type === 'application/octet-stream') &&
            typeof row.content_sha256 === 'string' && (
            <p><a href={`${api}/documents/${id(documentId)}/pdf`}>Download retained PDF</a></p>
          )}
          <RecordFields fields={{
            role: row.role, content_sha256: row.content_sha256, extraction_status: row.extraction_status,
            page_count: row.page_count, retrieved_at: row.retrieved_at, media_type: row.media_type,
            imported_at: row.imported_at, transport: row.transport,
            check_id: row.check_id, byte_count: row.byte_count, extractor_version: row.extractor_version, text_sha256: row.text_sha256,
          }} />
          <Typography component="h2" variant="h2">Extracted text preview</Typography>
          {row.extraction_status === 'ocr_needed' && <p>No usable embedded text was found. OCR may be needed.</p>}
          {row.extraction_status === 'partial_text' && <p>Some pages lack usable embedded text. OCR may be needed for those pages.</p>}
          {row.extraction_status === 'fetch_failed' && <p>The document could not be fetched. OCR need is unknown.</p>}
          {row.extraction_status === 'extract_failed' && <p>Text extraction failed. OCR need is unknown.</p>}
          <p style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>
            {row.text_preview ? show(row.text_preview) : 'No extracted text available.'}
          </p>
          {row.text_preview_truncated === true && <p>Preview limited to 4,000 characters.</p>}
          {Array.isArray(row.pages) && row.pages.map((value, index) => {
            const page = asItem(value);
            return (
              <details key={id(page.page) || index}>
                <summary>Page {show(page.page)}</summary>
                <p style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{show(page.text)}</p>
                {page.has_embedded_text === false && <p>{page.ocr_status === 'recognized'
                  ? 'Text recovered by OCR.' : 'No usable embedded text on this page.'}</p>}
                {page.text_truncated === true && <p>Embedded text exceeded the document retention limit.</p>}
                {page.truncated === true && <p>Page preview limited to 4,000 characters.</p>}
              </details>
            );
          })}
          {typeof row.pages_total === 'number' && row.pages_total > 0 && Array.isArray(row.pages) && (
            <Pagination page={pageIndex} size={size} data={{ items: row.pages.map(asItem), total: row.pages_total }}
              change={next => {
                const updated = new URLSearchParams(params);
                updated.set('text_page', String(next));
                setParams(updated);
              }} />
          )}
        </Paper>
      )}
    </>
  );
}
