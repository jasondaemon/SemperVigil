import { Fragment, useEffect, useId, useState, type FormEvent, type ReactNode } from 'react';
import {
  Alert, Box, Button, Checkbox, FormControlLabel, Link, Paper, Stack, TextField, Typography,
} from '@mui/material';
import { ListPagination } from './ListPagination';
import { loginPath } from './providers';
import { compactTimestamp } from './compactTimestamp';

const settingsPath = '/api/v1/admin-workspace/settings';
const sourcesPath = `${settingsPath}/sources`;
const cvePath = `${settingsPath}/cve`;

type Source = {
  id: string;
  name: string;
  kind: string | null;
  url: string | null;
  enabled: boolean;
  interval_minutes: number;
  tags: string[];
  paused_reason?: string | null;
  pause_until?: string | null;
  last_successful_poll_at?: string | null;
  last_article_at?: string | null;
  articles_acquired_today?: number;
  articles_acquired_per_day?: number;
  tactics?: { kind: string; enabled: boolean; priority: number }[];
};

type SourceUpdate = Pick<Source, 'name' | 'enabled' | 'interval_minutes'>;

type CveConfig = {
  enabled: boolean;
  schedule_minutes: number;
  retention_days: number;
  last_run_at?: string | null;
  nvd: { api_base: string; results_per_page: number } & Record<string, unknown>;
  filters: {
    min_cvss?: number | null;
    severities: string[];
    vendor_keywords: string[];
    product_keywords: string[];
    require_known_score?: boolean;
  } & Record<string, unknown>;
} & Record<string, unknown>;

class SettingsError extends Error {
  constructor(readonly status: number, detail: unknown) {
    super(status === 401 ? 'Your admin session has expired.' :
      status === 403 ? 'Your session does not have access to this operation.' :
      typeof detail === 'string' && detail ? detail : `The server could not complete this request (HTTP ${status}).`);
  }
}

async function request<T>(url: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(url, {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error',
    ...init, headers: { Accept: 'application/json', ...init.headers },
  });
  if (!response.ok) {
    const { detail } = await response.json().catch(() => ({})) ?? {};
    throw new SettingsError(response.status, detail);
  }
  return response.json();
}

export async function save<T>(url: string, body: object, method: 'PUT' | 'POST' = 'PUT'): Promise<T> {
  const { csrf_token } = await request<{ csrf_token?: string }>('/auth/oidc/session');
  if (typeof csrf_token !== 'string' || !csrf_token) {
    throw new Error('The session did not provide write authorization.');
  }
  return request<T>(url, {
    method,
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf_token },
    body: JSON.stringify(body),
  });
}

function SettingsErrorAlert({ error }: { error: unknown }) {
  return <Alert severity="error">
    {error instanceof Error ? error.message : 'The request failed.'}
    {error instanceof SettingsError && error.status === 401 && <> <Link href={loginPath}>Sign in</Link></>}
  </Alert>;
}

function SettingsData<T>({ path, children }: { path: string; children: (data: T) => ReactNode }) {
  const [result, setResult] = useState<{ data: T } | { error: unknown }>();
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    request<T>(path, { signal: controller.signal }).then(
      data => { if (!controller.signal.aborted) setResult({ data }); },
      error => { if (!controller.signal.aborted) setResult({ error }); },
    );
    return () => controller.abort();
  }, [path, attempt]);

  if (!result) return <Typography role="status">Loading settings…</Typography>;
  if ('error' in result) return <Stack spacing={2} alignItems="flex-start">
    <SettingsErrorAlert error={result.error} />
    <Button onClick={() => { setResult(undefined); setAttempt(attempt + 1); }}>Retry</Button>
  </Stack>;
  return <>{children(result.data)}</>;
}

function SettingsForm({ children, onSave, submitLabel = 'Save settings' }: {
  children: ReactNode;
  onSave: (data: FormData) => Promise<boolean>;
  submitLabel?: string;
}) {
  const [pending, setPending] = useState(false);
  const [revision, setRevision] = useState(0);
  const [message, setMessage] = useState('');
  const [failure, setFailure] = useState<{ error: unknown }>();

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    const data = new FormData(event.currentTarget);
    setPending(true);
    setFailure(undefined);
    setMessage('');
    try {
      const changed = await onSave(data);
      if (changed) setRevision(value => value + 1);
      setMessage(changed ? 'Settings saved.' : 'No changes to save.');
    } catch (error) {
      setFailure({ error });
    } finally {
      setPending(false);
    }
  }

  return <Box component="form" onSubmit={submit}>
    <Stack component="fieldset" disabled={pending} spacing={2} sx={{ border: 0, m: 0, p: 0, minWidth: 0 }}>
      <Fragment key={revision}>{children}</Fragment>
      <Box><Button type="submit" variant="contained" disabled={pending}>{submitLabel}</Button></Box>
    </Stack>
    {pending && <Typography role="status" sx={{ mt: 2 }}>Saving settings…</Typography>}
    {message && <Alert severity="success" sx={{ mt: 2 }}>{message}</Alert>}
    {failure && <Box sx={{ mt: 2 }}><SettingsErrorAlert error={failure.error} /></Box>}
  </Box>;
}

function SourceRow({ source, expanded, onToggle }: { source: Source; expanded: boolean; onToggle: () => void }) {
  const detailsId = useId();
  const [saved, setSaved] = useState<SourceUpdate>(source);
  const [pause, setPause] = useState(source.paused_reason);
  const [action, setAction] = useState<{ pending?: boolean; message?: string; error?: unknown }>({});
  const sourcePath = `${sourcesPath}/${encodeURIComponent(source.id)}`;

  async function run(kind: 'test' | 'resume') {
    setAction({ pending: true });
    try {
      if (kind === 'resume') {
        await save(`${sourcePath}/resume`, {}, 'POST');
        setPause(null);
        setSaved(current => ({ ...current, enabled: true }));
        setAction({ message: 'Source resumed.' });
      } else {
        const result = await save<{ status: string; http_status: number | null; found_count: number; accepted_count: number;
          extraction_samples?: { char_count?: number; passed_min_chars?: boolean }[] }>(`${sourcePath}/test`, {}, 'POST');
        const tested = (result.extraction_samples ?? []).filter(item => item.char_count !== undefined);
        setAction({ message: `${result.status}${result.http_status ? ` · HTTP ${result.http_status}` : ''} · ${result.found_count} found · ${result.accepted_count} would accept${tested.length ? ` · ${tested.filter(item => item.passed_min_chars).length}/${tested.length} body samples passed` : ''}` });
      }
    } catch (error) {
      setAction({ error });
    }
  }

  async function submit(data: FormData) {
    const update: SourceUpdate = {
      name: String(data.get('name')).trim(),
      enabled: data.has('enabled'),
      interval_minutes: Number(data.get('interval_minutes')),
    };
    if (!update.name) throw new Error('Enter a source name.');
    const changes: Partial<SourceUpdate> = {
      ...(saved.name !== update.name && { name: update.name }),
      ...(saved.enabled !== update.enabled && { enabled: update.enabled }),
      ...(saved.interval_minutes !== update.interval_minutes && { interval_minutes: update.interval_minutes }),
    };
    if (!Object.keys(changes).length) return false;
    setSaved(await save<SourceUpdate>(`${sourcesPath}/${encodeURIComponent(source.id)}`, changes));
    return true;
  }

  return <>
    <tr>
      <th scope="row"><span className="record-title" title={saved.name}>{saved.name}</span></th>
      <td>{pause ? 'Paused' : saved.enabled ? 'Enabled' : 'Disabled'}</td>
      <td>{source.kind || '—'}</td>
      <td>{saved.interval_minutes} min</td>
      <td>{compactTimestamp(source.last_successful_poll_at)}</td>
      <td>{compactTimestamp(source.last_article_at)}</td>
      <td>{source.articles_acquired_today ?? '—'}</td>
      <td>{source.articles_acquired_per_day?.toFixed(1) ?? '—'}</td>
      <td><span className="record-title" title={pause ?? undefined}>{pause || '—'}</span></td>
      <td><Button size="small" aria-label={`Details for ${saved.name}`} aria-expanded={expanded}
        aria-controls={expanded ? detailsId : undefined} onClick={onToggle}>Details</Button></td>
    </tr>
    {expanded && <tr><td colSpan={10} style={{ whiteSpace: 'normal', overflowWrap: 'anywhere' }}>
    <Box component="section" id={detailsId} aria-label={`${saved.name} settings`} sx={{ p: 1 }}>
    <Stack spacing={2}>
      <Typography component="h2" variant="h2">{saved.name}</Typography>
      <Box component="dl" sx={{ display: 'grid', gridTemplateColumns: 'auto 1fr', gap: 1, m: 0, '& dd': { m: 0 } }}>
        <dt>Source ID</dt><dd>{source.id}</dd>
        <dt>Type</dt><dd>{source.kind || 'Unspecified'}</dd>
        <dt>URL</dt><dd>{source.url || 'Unspecified'}</dd>
        <dt>Tags</dt><dd>{source.tags.join(', ') || 'None'}</dd>
        <dt>Activation</dt><dd>{pause ? 'Paused' : saved.enabled ? 'Enabled' : 'Disabled'}</dd>
        {pause && <><dt>Pause reason</dt><dd>{pause}{source.pause_until && ` · until ${compactTimestamp(source.pause_until)} ET`}</dd></>}
        <dt>Last successful poll (ET)</dt><dd>{compactTimestamp(source.last_successful_poll_at, 'None recorded')}</dd>
        <dt>Last article (ET)</dt><dd>{compactTimestamp(source.last_article_at, 'None recorded')}</dd>
        <dt>Acquisition tactics</dt><dd>{source.tactics?.map(tactic => `${tactic.kind} (${tactic.enabled ? 'enabled' : 'disabled'}, priority ${tactic.priority})`).join(', ') || 'Source default'}</dd>
      </Box>
      <SettingsForm onSave={submit}>
        <TextField label="Source name" name="name" defaultValue={saved.name} required />
        <TextField label="Polling interval (minutes)" name="interval_minutes" type="number"
          defaultValue={saved.interval_minutes} slotProps={{ htmlInput: { min: 1, step: 1 } }} required />
        <FormControlLabel label="Source enabled" control={<Checkbox key={String(saved.enabled)} name="enabled" defaultChecked={saved.enabled} />} />
      </SettingsForm>
      <Stack direction="row" spacing={1}>
        <Button onClick={() => void run('test')} disabled={action.pending}>Test acquisition</Button>
        {pause && <Button onClick={() => void run('resume')} disabled={action.pending}>Resume source</Button>}
      </Stack>
      {action.pending && <Typography role="status">Working…</Typography>}
      {action.message && <Alert severity="info">{action.message}</Alert>}
      {action.error !== undefined && <SettingsErrorAlert error={action.error} />}
    </Stack>
    </Box>
    </td></tr>}
  </>;
}

export function Sources() {
  const [revision, setRevision] = useState(0);
  const [expandedSource, setExpandedSource] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [size, setSize] = useState(25);
  const listPath = `${sourcesPath}?page=${page}&page_size=${size}`;
  return <Stack spacing={2}>
    <Paper component="details" variant="outlined" sx={{ p: 2 }}>
      <Typography component="summary" sx={{ cursor: 'pointer' }}>Add a source</Typography>
      <Box sx={{ mt: 2 }}><SettingsForm submitLabel="Create source" onSave={async data => {
        await save(sourcesPath, { name: String(data.get('name')).trim(), url: String(data.get('url')).trim(),
          kind: String(data.get('kind')), interval_minutes: Number(data.get('interval_minutes')) }, 'POST');
        setPage(1);
        setRevision(value => value + 1);
        return true;
      }}>
        <TextField label="New source name" name="name" required />
        <TextField label="Source URL" name="url" type="url" required />
        <label>Acquisition type <select name="kind"><option value="rss">RSS</option>
          <option value="html_index">HTML index</option></select></label>
        <TextField label="New source polling interval (minutes)" name="interval_minutes" type="number" defaultValue={60}
          slotProps={{ htmlInput: { min: 1, step: 1 } }} required />
        <Typography>New sources start disabled until you test and enable them.</Typography>
      </SettingsForm></Box>
    </Paper>
    <Typography color="text.secondary">Acquisition dates use Eastern Time. The daily average covers the last seven complete local days, including days with no acquisitions.</Typography>
    <SettingsData<{ sources: Source[]; total: number }> key={`${revision}:${listPath}`} path={listPath}>{({ sources, total }) => <>
      {sources.length ? <Paper variant="outlined" className="content-table compact-table"
        tabIndex={0} role="region" aria-label="Sources table scroll area">
        <table aria-label="Sources">
          <thead><tr><th>Source</th><th>Status</th><th>Type</th><th>Poll interval</th>
            <th>Last successful poll (ET)</th><th>Last article (ET)</th><th>Acquired today (ET)</th><th>Avg acquired/day (7 days)</th><th>Pause reason</th><th>Actions</th></tr></thead>
          <tbody>{sources.map(source => <SourceRow key={source.id} source={source}
            expanded={expandedSource === source.id}
            onToggle={() => setExpandedSource(current => current === source.id ? null : source.id)} />)}</tbody>
        </table>
      </Paper>
        : <Alert severity="info">No sources found on this page.</Alert>}
      <ListPagination page={page} size={size} total={total}
        onPage={next => { setExpandedSource(null); setPage(next); }}
        onSize={next => { setExpandedSource(null); setSize(next); setPage(1); }} />
    </>}</SettingsData>
  </Stack>;
}

const severities = ['CRITICAL', 'HIGH', 'MEDIUM', 'LOW'];

function CveForm({ settings }: { settings: CveConfig }) {
  const [saved, setSaved] = useState(settings);
  const { last_run_at, ...config } = saved;
  const { nvd, filters } = config;

  async function submit(data: FormData) {
    const text = (name: string) => String(data.get(name));
    const keywords = (key: 'vendor_keywords' | 'product_keywords') => {
      const value = text(key);
      return value === filters[key].join('\n') ? filters[key] : value.split('\n').map(line => line.trim()).filter(Boolean);
    };
    const apiBase = text('api_base').trim();
    if (!apiBase) throw new Error('Enter an NVD API base URL.');
    const selected = new Set(data.getAll('severities'));
    const nextSeverities = [
      ...filters.severities.filter(item => !severities.includes(item) || selected.has(item)),
      ...severities.filter(item => selected.has(item) && !filters.severities.includes(item)),
    ];
    const knownScore = data.has('require_known_score');
    const score = text('min_cvss');
    const minScore = score === '' ? (filters.min_cvss === undefined ? undefined : null) : Number(score);
    const next = {
      ...config,
      enabled: data.has('enabled'),
      ...(data.has('kev_enabled') !== (config.kev_enabled ?? true) && { kev_enabled: data.has('kev_enabled') }),
      schedule_minutes: Number(text('schedule_minutes')),
      retention_days: Number(text('retention_days')),
      nvd: { ...nvd, api_base: apiBase, results_per_page: Number(text('results_per_page')) },
      filters: {
        ...filters,
        ...(minScore !== undefined && { min_cvss: minScore }),
        severities: nextSeverities,
        ...(knownScore !== (filters.require_known_score ?? false) && { require_known_score: knownScore }),
        vendor_keywords: keywords('vendor_keywords'),
        product_keywords: keywords('product_keywords'),
      },
    };
    if (JSON.stringify(config) === JSON.stringify(next)) return false;
    await save(cvePath, { settings: next });
    setSaved({ ...next, last_run_at });
    return true;
  }

  return <Stack spacing={2}>
    <Paper component="section" variant="outlined" sx={{ p: 2 }}>
      <Stack spacing={2}>
        <Typography component="h2" variant="h2">NVD synchronization</Typography>
        <Typography color="text.secondary">Last successful sync {last_run_at || 'has not been recorded'}</Typography>
        <SettingsForm onSave={submit}>
          <FormControlLabel label="CVE sync enabled" control={<Checkbox name="enabled" defaultChecked={config.enabled} />} />
          <TextField label="Sync interval (minutes)" name="schedule_minutes" type="number" required
            defaultValue={config.schedule_minutes} slotProps={{ htmlInput: { step: 1 } }} />
          <TextField label="NVD API base URL" name="api_base" required defaultValue={nvd.api_base} />
          <TextField label="NVD results per page" name="results_per_page" type="number" required
            defaultValue={nvd.results_per_page} slotProps={{ htmlInput: { step: 1 } }} />
          <TextField label="Retention (days)" name="retention_days" type="number" required
            defaultValue={config.retention_days} slotProps={{ htmlInput: { step: 1 } }} />
          <Typography component="h3" variant="h2">CVE filters</Typography>
          <TextField label="Minimum CVSS score" name="min_cvss" type="number"
            defaultValue={filters.min_cvss ?? ''} helperText="Leave empty for no minimum."
            slotProps={{ htmlInput: { min: 0, max: 10, step: 'any' } }} />
          <FormControlLabel label="Require a known score"
            control={<Checkbox name="require_known_score" defaultChecked={filters.require_known_score ?? false} />} />
          <Box component="fieldset" sx={{ m: 0, border: 0, p: 0 }}>
            <Typography component="legend">Severities</Typography>
            {severities.map(severity => <FormControlLabel key={severity} label={severity.toLowerCase()}
              control={<Checkbox name="severities" value={severity} defaultChecked={filters.severities.includes(severity)} />} />)}
          </Box>
          <TextField label="Vendor keywords" name="vendor_keywords" multiline helperText="One keyword per line."
            defaultValue={filters.vendor_keywords.join('\n')} />
          <TextField label="Product keywords" name="product_keywords" multiline helperText="One keyword per line."
            defaultValue={filters.product_keywords.join('\n')} />
          <Typography component="h3" variant="h2">Known Exploited Vulnerabilities (KEV)</Typography>
          <FormControlLabel label="Check CVEs against the CISA KEV catalog"
            control={<Checkbox name="kev_enabled" defaultChecked={config.kev_enabled !== false} />} />
        </SettingsForm>
      </Stack>
    </Paper>
  </Stack>;
}

export function CveSettings() {
  return <SettingsData<{ settings: CveConfig }> path={cvePath}>
    {({ settings }) => <CveForm settings={settings} />}
  </SettingsData>;
}
