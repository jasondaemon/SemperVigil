import { useEffect, useRef, useState } from 'react';
import {
  Alert, Box, Button, Link, Paper, Stack, TextField, Typography,
} from '@mui/material';
import { loginPath } from './providers';

const api = '/api/v1/admin-workspace/inference-config';
const luna = 'gpt-6-luna';
const stages = {
  summarize_article: 'Article summary',
  summarize_breach_report: 'Breach Report summary',
  article_context_pack: 'Article context pack',
  article_enrich_products: 'Article products',
  cve_enrich_products: 'CVE products',
  article_enrich_threat_actors: 'Article threat actors',
  cve_enrich_threat_actors: 'CVE threat actors',
};
type Stage = keyof typeof stages;
type Options = Record<string, unknown>;
type Prompt = { id?: string; name?: string; version?: string; system_template: string; user_template: string };
type Snapshot = {
  prompt: Prompt;
  schema: Options | null;
  profile: { id?: string; name?: string; params: Options };
  route: {
    attempts: { provider: Options; model: { id?: string; model_name: string; default_params?: Options } }[];
    rules?: Options;
  };
};
type Current = { revision_id: string | null; generation: number };
type Settings = { current: Current } & (
  | { origin: 'revision'; snapshot: Snapshot }
  | { origin: 'existing'; profile_name: string; model_name: string; prompt: Prompt }
  | { origin: 'unconfigured'; reason: string }
);
type Revision = { revision_id: string; snapshot: Snapshot; created_at: string; created_by: string };
type Audit = {
  generation: number; action: 'activate' | 'rollback'; from_revision_id: string | null;
  to_revision_id: string | null; actor: string; reason: string; created_at: string;
};
type History = { current: Current; revisions: Revision[] };
type Article = { id: number; title: string | null; source_id: string };
type Input = { article_id: number; title: string | null; input_sha256: string; characters: number };
type Evaluation = {
  raw: string; parsed?: unknown; schema_valid: boolean; input_sha256: string;
  revision_id?: string; article_id: number | null; created_at?: string;
  baseline: { output: unknown; model?: string; generated_at?: string } | null;
  qualification_passed?: boolean; expected_items_sha256?: string; expected_items_empty?: boolean;
};

const errorMessages: Record<string, string> = {
  inference_article_not_found: 'This article is no longer available. Choose another article.',
  inference_article_input_empty: 'This article has no stored text. Choose another article.',
  inference_article_input_changed: 'This article changed. Select it again to preview the updated input.',
  inference_config_auth_unavailable: 'Admin authentication is unavailable.',
  inference_config_current_changed: 'The active configuration changed. Reload current settings before trying again.',
  inference_config_evaluation_failed: 'Evaluation failed. Check the candidate model, input limits, and server budget configuration.',
  inference_config_evaluation_not_found: 'This revision has no saved evaluation.',
  inference_config_evaluation_required: 'This revision needs a passing evaluation before activation.',
  inference_config_execution_disabled: 'Revision activation and rollback are disabled on this server.',
  inference_config_invalid_transition: 'This routing change is unavailable. Reload current settings and check activation history.',
  inference_config_legacy_route_unavailable: 'This stage needs a usable existing configuration before a starter draft can be prepared.',
  inference_config_revision_not_found: 'This revision is no longer available. Reload current settings.',
  inference_config_starter_unavailable: 'A starter draft needs one enabled official OpenAI provider and a configured prompt and schema for the stage.',
  invalid_inference_config_draft: 'The server rejected this draft. Review the prompt and model options.',
};

class RequestError extends Error {
  constructor(readonly status: number, readonly code?: string) {
    super(status === 401 ? 'Your admin session has expired.' :
      status === 403 ? 'Your session does not have access to this operation.' :
      status === 429 ? 'The evaluation budget has been reached.' :
      (code && errorMessages[code]) || `The server could not complete this request (HTTP ${status}).`);
  }
}

async function request<T>(url: string, signal?: AbortSignal, write?: { body: object; csrf: string }): Promise<T> {
  const response = await fetch(url, {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error', signal,
    ...(write ? {
      method: 'POST',
      headers: { Accept: 'application/json', 'Content-Type': 'application/json', 'X-CSRF-Token': write.csrf },
      body: JSON.stringify(write.body),
    } : { headers: { Accept: 'application/json' } }),
  });
  if (!response.ok) {
    const { detail } = await response.json().catch(() => ({}));
    throw new RequestError(response.status, typeof detail === 'string' ? detail : detail?.code);
  }
  return response.json();
}

async function write<T>(url: string, body: object): Promise<T> {
  const { csrf_token } = await request<{ csrf_token: string }>('/auth/oidc/session');
  if (!csrf_token || typeof csrf_token !== 'string') throw new Error('The server did not provide write authorization.');
  return request<T>(url, undefined, { body, csrf: csrf_token });
}

function ErrorAlert({ error }: { error: Error }) {
  return <Alert severity="error">
    {error.message}{error instanceof RequestError && error.status === 401 && <> <Link href={loginPath}>Sign in</Link></>}
  </Alert>;
}

function fields(snapshot?: Snapshot, settings?: Settings) {
  const model = snapshot?.route.attempts[0].model;
  const params = { ...model?.default_params, ...snapshot?.profile.params };
  const existing = settings?.origin === 'existing' ? settings : undefined;
  const prompt = snapshot?.prompt ?? existing?.prompt;
  return {
    name: snapshot?.profile.name ?? existing?.profile_name ?? '',
    model: model?.model_name ?? existing?.model_name ?? luna,
    outputLimit: String(params.max_completion_tokens ?? params.max_tokens ?? ''),
    inputLimit: String(params.max_input_chars ?? ''),
    system: prompt?.system_template ?? '',
    user: prompt?.user_template ?? '',
  };
}
type Fields = ReturnType<typeof fields>;

function readLimit(value: string, max = Number.MAX_SAFE_INTEGER) {
  if (!value) return undefined;
  const limit = Number(value);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > max) {
    throw new Error(`Enter a whole-number limit from 1 to ${max.toLocaleString()}.`);
  }
  return limit;
}

function editSnapshot(base: Snapshot, modified: Fields): Snapshot {
  const original = fields(base);
  const next = structuredClone(base);
  next.profile.name = modified.name.trim();
  if (modified.system !== original.system || modified.user !== original.user) {
    const { name } = base.prompt;
    next.prompt = { ...(name === undefined ? {} : { name }), system_template: modified.system, user_template: modified.user };
  }
  const attempt = next.route.attempts[0];
  if (modified.model !== original.model) attempt.model = { model_name: modified.model };
  const params = next.profile.params;
  const defaults = attempt.model.default_params ?? {};
  if (modified.outputLimit !== original.outputLimit) {
    const limit = readLimit(modified.outputLimit);
    delete params.max_tokens;
    delete params.max_completion_tokens;
    delete defaults.max_tokens;
    delete defaults.max_completion_tokens;
    if (limit !== undefined) params.max_completion_tokens = limit;
  }
  if (modified.inputLimit !== original.inputLimit) {
    const limit = readLimit(modified.inputLimit, 60_000);
    delete params.max_input_chars;
    delete defaults.max_input_chars;
    if (limit !== undefined) params.max_input_chars = limit;
  }
  return next;
}

function date(value: string) {
  return new Date(value).toLocaleString();
}

function Panel({ heading, children }: { heading: string; children: React.ReactNode }) {
  return <Paper component="section" variant="outlined" sx={{ p: { xs: 2, sm: 3 } }}>
    <Stack spacing={2}>
      <Typography component="h2" variant="h2">{heading}</Typography>
      {children}
    </Stack>
  </Paper>;
}

function Output({ value }: { value: unknown }) {
  if (Array.isArray(value)) {
    return value.length ? <ul>{value.map((item, index) => <li key={index}><Output value={item} /></li>)}</ul> : <>None</>;
  }
  if (value && typeof value === 'object') {
    return <dl>{Object.entries(value).map(([key, item]) => <Box key={key} sx={{ mb: 1 }}>
      <Typography component="dt" fontWeight={600}>{key.replaceAll('_', ' ')}</Typography>
      <Box component="dd" sx={{ ml: 2 }}><Output value={item} /></Box>
    </Box>)}</dl>;
  }
  return <Box component="span" sx={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>
    {typeof value === 'boolean' ? (value ? 'Yes' : 'No') : String(value ?? 'None')}
  </Box>;
}

function displayOutput(value: unknown) {
  if (typeof value === 'string') {
    try { return JSON.parse(value); } catch { return value; }
  }
  return value;
}

function Comparison({ result, revision }: { result: Evaluation; revision: Revision }) {
  const { baseline } = result;
  return <Stack spacing={2}>
    <Alert severity={result.schema_valid && result.qualification_passed !== false ? 'success' : 'warning'}>
      {result.qualification_passed !== undefined
        ? result.qualification_passed ? 'Output matched the expected results.' : 'Output did not match the expected results.'
        : result.schema_valid ? 'Candidate passed schema validation.' : 'Candidate failed schema validation.'}
    </Alert>
    <Box sx={{ display: 'grid', gridTemplateColumns: { xs: 'minmax(0, 1fr)', md: 'repeat(2, minmax(0, 1fr))' }, gap: 2 }}>
      <Stack spacing={1}>
        <Typography component="h3" fontWeight={700}>Stored baseline</Typography>
        <Typography color="text.secondary">{[baseline?.model, baseline?.generated_at && date(baseline.generated_at)].filter(Boolean).join(' · ')}</Typography>
        <Output value={displayOutput(baseline?.output || 'No stored baseline for this evaluation.')} />
      </Stack>
      <Stack spacing={1}>
        <Typography component="h3" fontWeight={700}>Candidate output</Typography>
        <Typography color="text.secondary">{revision.snapshot.route.attempts[0].model.model_name}</Typography>
        <Output value={result.parsed ?? displayOutput(result.raw || 'No candidate output was returned.')} />
      </Stack>
    </Box>
    <Typography variant="body2" sx={{ overflowWrap: 'anywhere' }}>
      {result.article_id && <>Article {result.article_id} · </>}
      Candidate revision {result.revision_id ?? revision.revision_id}
      {result.created_at && <> · {date(result.created_at)}</>}<br />
      Input SHA-256 {result.input_sha256}
      {result.expected_items_sha256 && <><br />Expected results SHA-256 {result.expected_items_sha256}</>}
    </Typography>
  </Stack>;
}

export default function InferenceConfig() {
  const [stage, setStage] = useState<Stage>('summarize_article');
  const [settings, setSettings] = useState<Settings>();
  const [history, setHistory] = useState<History>();
  const [audit, setAudit] = useState<Audit[]>([]);
  const [starter, setStarter] = useState<Snapshot>();
  const [starterError, setStarterError] = useState<Error>();
  const [selected, setSelected] = useState('');
  const [edited, setEdited] = useState<Fields>();
  const [query, setQuery] = useState('');
  const [articles, setArticles] = useState<Article[]>();
  const [input, setInput] = useState<Input>();
  const [comparison, setComparison] = useState<Evaluation>();
  const [reason, setReason] = useState('');
  const [loading, setLoading] = useState(true);
  const [working, setWorking] = useState('');
  const [error, setError] = useState<Error>();
  const [notice, setNotice] = useState('');
  const [reload, setReload] = useState(0);
  const [stale, setStale] = useState(false);
  const operation = useRef(false);
  const route = `${api}/routes/${stage}`;
  const extraction = stage.includes('_enrich_');
  const revision = history?.revisions.find(item => item.revision_id === selected);
  const snapshot = revision?.snapshot ?? (settings?.origin === 'revision' ? settings.snapshot : starter);
  const initial = fields(snapshot, settings);
  const currentFields = edited ?? initial;
  const dirty = (Object.keys(initial) as (keyof Fields)[]).some(key => currentFields[key] !== initial[key]);
  const busy = loading || Boolean(working);
  const saved = revision && !dirty ? revision : undefined;
  const revisionPath = saved && `${route}/revisions/${encodeURIComponent(saved.revision_id)}`;
  const install = saved && saved.revision_id !== history?.current.revision_id;
  const canRollback = install && (audit.length === 50 || audit.some(entry => entry.to_revision_id === saved?.revision_id));

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    async function load() {
      try {
        const [nextSettings, nextHistory, nextAudit] = await Promise.all([
          request<Settings>(`${route}/current-settings`, signal),
          request<History>(`${route}/revisions`, signal),
          request<{ audit: Audit[] }>(`${route}/audit`, signal),
        ]);
        if (signal.aborted) return;
        if (nextSettings.current.generation !== nextHistory.current.generation ||
            nextSettings.current.revision_id !== nextHistory.current.revision_id) {
          throw new Error('The active configuration changed while loading. Reload current settings.');
        }
        setSettings(nextSettings);
        setHistory(nextHistory);
        setAudit(nextAudit.audit);
        setSelected(id => nextHistory.revisions.some(item => item.revision_id === id) ? id : '');
        if (nextSettings.origin !== 'revision') {
          try {
            const nextStarter = await request<Snapshot>(`${route}/starter`, signal);
            if (!signal.aborted) setStarter(nextStarter);
          } catch (cause) {
            if (!signal.aborted) setStarterError(cause as Error);
          }
        }
      } catch (cause) {
        if (!signal.aborted) setError(cause as Error);
      } finally {
        if (!signal.aborted) setLoading(false);
      }
    }
    void load();
    return () => controller.abort();
  }, [route, reload]);

  function resetStageView() {
    setSettings(undefined);
    setHistory(undefined);
    setAudit([]);
    setStarter(undefined);
    setStarterError(undefined);
    setEdited(undefined);
    setInput(undefined);
    setComparison(undefined);
    setArticles(undefined);
    setQuery('');
    setReason('');
    setError(undefined);
    setNotice('');
    setStale(false);
    setLoading(true);
  }

  async function perform(label: string, action: () => Promise<void>) {
    if (busy || operation.current) return;
    operation.current = true;
    setWorking(label);
    setError(undefined);
    setNotice('');
    try {
      await action();
    } catch (cause) {
      if (cause instanceof RequestError && cause.code === 'inference_config_current_changed') setStale(true);
      if (cause instanceof RequestError && cause.code === 'inference_article_input_changed') setInput(undefined);
      setError(cause as Error);
    } finally {
      operation.current = false;
      setWorking('');
    }
  }

  const discard = () => !dirty || window.confirm('Discard unsaved configuration changes?');

  function save() {
    if (!snapshot || !history || !currentFields.name.trim()) return;
    void perform('Saving draft…', async () => {
      const draft = await write<Revision>(`${route}/revisions`, { snapshot: editSnapshot(snapshot, currentFields) });
      setHistory({ ...history, revisions: [draft, ...history.revisions] });
      setSelected(draft.revision_id);
      setEdited(undefined);
      setComparison(undefined);
      setNotice('Draft saved. Future edits will create another revision.');
    });
  }

  function transition(action: 'activate' | 'rollback', id: string | null) {
    if (!history || !reason.trim() || stale) return;
    void perform('Updating routing…', async () => {
      await write<Audit>(`${route}/${action}`, {
        revision_id: id, expected_revision_id: history.current.revision_id,
        expected_generation: history.current.generation, reason: reason.trim(),
      });
      resetStageView();
      setNotice('Routing updated.');
      setReload(value => value + 1);
    });
  }

  return <Stack spacing={2.5}>
    <Panel heading="Pipeline configuration">
      <Stack direction="row" useFlexGap flexWrap="wrap" spacing={1} role="group" aria-label="Pipeline stages">
        {Object.entries(stages).map(([key, name]) => <Button key={key} disabled={busy}
          aria-pressed={stage === key} variant={stage === key ? 'contained' : 'outlined'} onClick={() => {
            if (stage === key || !discard()) return;
            setSelected('');
            resetStageView();
            setStage(key as Stage);
          }}>{name}</Button>)}
      </Stack>
      {settings?.origin === 'revision' && <Typography>
        Active revision {settings.snapshot.profile.name || settings.current.revision_id} · {settings.snapshot.route.attempts[0].model.model_name}
      </Typography>}
      {settings?.origin === 'existing' && <Typography>Existing routing · {settings.profile_name} · {settings.model_name}</Typography>}
      {settings?.origin === 'unconfigured' && <Typography>This stage has no active configuration.</Typography>}
      <Box><Button variant="outlined" disabled={busy} onClick={() => {
        if (!discard()) return;
        resetStageView();
        setReload(value => value + 1);
      }}>Reload current settings</Button></Box>
      {(loading || working || notice) && <Typography role="status">{working || (loading ? 'Loading stage settings…' : notice)}</Typography>}
      {error && <ErrorAlert error={error} />}
    </Panel>

    {history && <Panel heading="Edit configuration">
      <TextField select label="Configuration to edit and evaluate" value={selected} disabled={busy}
        slotProps={{ select: { native: true } }}
        onChange={event => {
          if (!discard()) return;
          setSelected(event.target.value);
          setEdited(undefined);
          setComparison(undefined);
        }}>
        <option value="">Current settings</option>
        {history.revisions.map(item => <option key={item.revision_id} value={item.revision_id}>
          {item.snapshot.profile.name || 'Unnamed revision'} · {date(item.created_at)}
          {item.revision_id === history.current.revision_id ? ' · Active' : ''}
        </option>)}
      </TextField>
      {revision && <Typography variant="body2" sx={{ overflowWrap: 'anywhere' }}>
        Revision {revision.revision_id} · Created by {revision.created_by}
      </Typography>}
      {!snapshot && starterError && <ErrorAlert error={starterError} />}
      {(snapshot || settings?.origin === 'existing') && <Stack component="form" spacing={2} onSubmit={event => {
        event.preventDefault();
        save();
      }}>
        <Box sx={{ display: 'grid', gridTemplateColumns: { xs: '1fr', sm: 'repeat(2, minmax(0, 1fr))' }, gap: 2 }}>
          {([
            ['name', 'Draft name'], ['model', 'Candidate model'],
            ['outputLimit', 'Maximum output tokens'], ['inputLimit', 'Maximum input characters'],
            ['system', 'System instructions'], ['user', 'User prompt template'],
          ] as const).map(([key, label]) => {
            const limit = key === 'outputLimit' || key === 'inputLimit';
            const prompt = key === 'system' || key === 'user';
            return <TextField key={key} label={label} value={currentFields[key]} disabled={busy || !snapshot}
              required={key === 'name' && Boolean(snapshot)} multiline={prompt} minRows={prompt ? 4 : undefined}
              sx={prompt ? { gridColumn: '1 / -1' } : undefined}
              type={limit ? 'number' : undefined} select={key === 'model'}
              slotProps={{
                select: key === 'model' ? { native: true } : undefined,
                htmlInput: limit ? { min: 1, step: 1, max: key === 'inputLimit' ? 60_000 : undefined } : undefined,
              }}
              onChange={event => {
                setEdited({ ...currentFields, [key]: event.target.value });
                setComparison(undefined);
              }}>
              {key === 'model' && (initial.model === luna ? [luna] : [luna, initial.model]).map(model =>
                <option key={model} value={model}>{model === luna ? 'GPT-6 Luna' : model}</option>)}
            </TextField>;
          })}
        </Box>
        {snapshot && <Box><Button type="submit" variant="contained" disabled={busy || !currentFields.name.trim()}>
          Save draft
        </Button></Box>}
      </Stack>}
    </Panel>}

    {history && <Panel heading="Compare outputs">
      {extraction ? <Alert severity="info">
        Extraction qualification requires passing fixture evaluations with and without expected matches.
        This screen can load an existing receipt and manage previously qualified revisions.
        Stored-article evaluation and fixture entry are unavailable here for extraction stages.
      </Alert> : <>
        <Typography>Evaluation runs the saved GPT-6 Luna candidate through the server’s OpenAI budget and compares it with the article’s stored output.</Typography>
        <Stack component="form" direction={{ xs: 'column', sm: 'row' }} spacing={1} onSubmit={event => {
          event.preventDefault();
          void perform('Searching stored articles…', async () => {
            setInput(undefined);
            setComparison(undefined);
            setArticles(undefined);
            const search = new URLSearchParams({ query: query.trim() });
            setArticles((await request<{ articles: Article[] }>(`${api}/articles?${search}`)).articles);
          });
        }}>
          <TextField label="Find stored articles" value={query} type="search" fullWidth disabled={busy}
            slotProps={{ htmlInput: { maxLength: 120 } }} onChange={event => setQuery(event.target.value)} />
          <Button type="submit" variant="outlined" disabled={busy}>Search</Button>
        </Stack>
        {articles && (articles.length ? <TextField select label="Evaluation article"
          value={input?.article_id ?? ''} disabled={busy} slotProps={{ select: { native: true } }}
          onChange={event => {
            const id = event.target.value;
            void perform('Previewing article input…', async () => {
              setInput(undefined);
              setComparison(undefined);
              if (id) setInput(await request<Input>(`${api}/articles/${encodeURIComponent(id)}/input`));
            });
          }}>
          <option value="">Choose an article</option>
          {articles.map(article => <option key={article.id} value={article.id}>
            {article.title || `Article ${article.id}`} · {article.source_id}
          </option>)}
        </TextField> : <Typography>No stored articles matched your search.</Typography>)}
        {input && <Typography variant="body2" sx={{ overflowWrap: 'anywhere' }}>
          {input.title || `Article ${input.article_id}`} · {input.characters} characters<br />
          Input SHA-256 {input.input_sha256}
        </Typography>}
      </>}
      {!saved && <Typography>Save or select a revision to see its evaluation.</Typography>}
      <Stack direction="row" useFlexGap flexWrap="wrap" spacing={1}>
        {!extraction && <Button variant="contained"
          disabled={busy || !revisionPath || !input || input.characters > Number(currentFields.inputLimit || 60_000)}
          onClick={() => revisionPath && input && void perform('Evaluating saved revision…', async () => {
            setComparison(undefined);
            setComparison(await write<Evaluation>(`${revisionPath}/evaluate`, {
              article_id: input.article_id, expected_input_sha256: input.input_sha256,
            }));
          })}>Evaluate saved revision</Button>}
        <Button variant="outlined" disabled={busy || !revisionPath}
          onClick={() => revisionPath && void perform('Loading saved evaluation…', async () => {
            setComparison(undefined);
            setComparison(await request<Evaluation>(`${revisionPath}/evaluation`));
          })}>Load latest result</Button>
      </Stack>
      {!extraction && input && input.characters > Number(currentFields.inputLimit || 60_000) &&
        <Alert severity="warning">This article exceeds the candidate’s input character limit.</Alert>}
      {comparison && saved && <Comparison result={comparison} revision={saved} />}
    </Panel>}

    {history && <Panel heading="Activate or roll back">
      <Typography>Activation requires a passing evaluation. Rollback restores previously active routing.</Typography>
      <TextField label="Reason for changing the active revision" value={reason} disabled={busy}
        slotProps={{ htmlInput: { maxLength: 1000 } }} onChange={event => setReason(event.target.value)} />
      <Stack direction="row" useFlexGap flexWrap="wrap" spacing={1}>
        <Button variant="contained" disabled={busy || stale || !reason.trim() || !install}
          onClick={() => saved && transition('activate', saved.revision_id)}>Activate selected revision</Button>
        <Button variant="outlined" disabled={busy || stale || !reason.trim() || !canRollback}
          onClick={() => saved && transition('rollback', saved.revision_id)}>Roll back to selected revision</Button>
        <Button variant="outlined" disabled={busy || stale || !reason.trim() || !history.current.revision_id}
          onClick={() => { if (discard()) transition('rollback', null); }}>Restore existing routing</Button>
      </Stack>
      <Box component="details" open>
        <Typography component="summary" fontWeight={600}>Activation history</Typography>
        {!audit.length ? <Typography>No routing changes have been recorded.</Typography> :
          <Box component="ol" sx={{ pl: 3, overflowWrap: 'anywhere' }}>
            {audit.map(entry => <Box component="li" key={entry.generation} sx={{ mb: 1 }}>
              {date(entry.created_at)} · {entry.action === 'activate' ? 'Activated' : 'Rolled back'} · {entry.actor}<br />
              {entry.from_revision_id ?? 'Existing routing'} → {entry.to_revision_id ?? 'Existing routing'}<br />
              {entry.reason}
            </Box>)}
          </Box>}
      </Box>
    </Panel>}
  </Stack>;
}
