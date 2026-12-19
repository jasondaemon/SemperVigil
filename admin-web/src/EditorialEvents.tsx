import { useState, type FormEvent } from 'react';
import { Alert, Button, Stack, TextField, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { isUnauthorized, loginPath, readJson } from './providers';

const base = '/api/v1/admin-workspace/editorial/events';
type Row = { slug: string; revision_sha: string; title: string; review_decision: string | null; serving: boolean; published_at: string | null; publish_at: string | null; byline: string | null };
type Paragraph = { text: string; citations: number[] };
type Report = {
  title: string;
  public_byline?: string;
  summary: Paragraph;
  sections: { heading: string; paragraphs: Paragraph[] }[];
  sources: { title: string; url: string }[];
} & Record<string, unknown>;
type Revision = {
  report: Report;
  review: { decision: string; rationale: string } | null;
  serving: { revision_sha: string } | null;
  publication_approval_available: boolean;
  owner_approved: boolean;
  publish_at: string | null;
  can_edit: boolean;
  current_revision: string | null;
};

async function ownerAction(url: string, body?: object) {
  const session = await readJson('/auth/oidc/session') as { csrf_token?: string };
  if (!session.csrf_token) throw new Error('Sign in again to confirm approval.');
  const response = await fetch(url, {
    method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error',
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
    ...(body ? { body: JSON.stringify(body) } : {}),
  });
  if (response.status === 409) {
    const { detail } = await response.json() as { detail?: string };
    throw new Error(detail || 'This revision or approval view changed. Reopen the current draft.');
  }
  if (response.status === 422) throw new Error('Check the required fields, HTTPS sources, and citation numbers.');
  if (!response.ok) throw new Error('This owner action could not be completed.');
  return await response.json() as { token?: string; revision_sha: string; report?: Revision['report'] };
}

function AssignTopic({ assigned }: { assigned: () => void }) {
  const [topic, setTopic] = useState('');
  const [slug, setSlug] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError('');
    setBusy(true);
    try {
      await ownerAction(`${base}/topics`, { slug, topic });
      setSlug('');
      setTopic('');
      assigned();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Topic assignment failed.');
    } finally {
      setBusy(false);
    }
  }
  return <Stack component="form" spacing={1} onSubmit={submit}>
    <TextField label="Topic for Jorge" value={topic} required onChange={e => setTopic(e.target.value)} />
    <TextField label="Article URL slug" value={slug} required onChange={e => setSlug(e.target.value)}
      slotProps={{ htmlInput: { pattern: '[a-z0-9]+(?:-[a-z0-9]+)*', maxLength: 100 } }} />
    <Button type="submit" disabled={busy}>Assign to Jorge</Button>
    {error && <Alert severity="error">{error}</Alert>}
  </Stack>;
}

function OwnerConfirmation({ url, revisionSha, confirmed }: { url: string; revisionSha: string; confirmed: () => void }) {
  const [view, setView] = useState<Awaited<ReturnType<typeof ownerAction>>>();
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  async function act() {
    setBusy(true);
    setError('');
    try {
      const result = view?.token ? await ownerAction(`${url}/approve`, { token: view.token })
        : await ownerAction(`${url}/approval-view`);
      if (result.revision_sha !== revisionSha) throw new Error('Unexpected revision.');
      if (view?.token) confirmed();
      setView(result.token ? result : undefined);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Owner action failed.');
      setView(undefined);
    } finally {
      setBusy(false);
    }
  }
  return <Stack spacing={1}>
    {view?.report && <Alert severity="info">Confirm the exact reviewed revision and byline below.
      <pre style={{ whiteSpace: 'pre-wrap' }}>{JSON.stringify(view.report, null, 2)}</pre></Alert>}
    {error && <Alert severity="error">{error}</Alert>}
    <Button variant="outlined" disabled={busy} onClick={() => void act()}>
      {view?.token ? `Approve revision ${revisionSha} for publication` : 'Open exact approval view'}
    </Button>
  </Stack>;
}

function Replacement({ url, revision }: { url: string; revision: Revision }) {
  const [replacement, setReplacement] = useState(() => JSON.stringify(revision.report, null, 2));
  const [feedback, setFeedback] = useState('');
  const [result, setResult] = useState<{ diff: string }>();
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  async function preview(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError('');
    setResult(undefined);
    let report: unknown;
    try {
      report = JSON.parse(replacement);
    } catch {
      setError('The replacement must be valid report JSON.');
      return;
    }
    setBusy(true);
    try {
      const session = await readJson('/auth/oidc/session') as { csrf_token?: string };
      if (!session.csrf_token) throw new Error('Sign in again to preview changes.');
      const response = await fetch(`${url}/replacement-preview`, {
        method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error',
        headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
        body: JSON.stringify({ report, feedback }),
      });
      if (response.status === 409) throw new Error('This revision has changed. Reopen the current draft.');
      if (response.status === 422) throw new Error('Check the report structure and citation numbers.');
      if (!response.ok) throw new Error('The replacement preview could not be loaded.');
      setResult(await response.json() as { diff: string });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'The replacement preview could not be loaded.');
    } finally {
      setBusy(false);
    }
  }

  return (
    <Stack component="form" spacing={2} onSubmit={preview}>
      <TextField label="Replacement report" value={replacement} onChange={event => setReplacement(event.target.value)} multiline minRows={8} />
      <TextField label="Editorial feedback" value={feedback} onChange={event => setFeedback(event.target.value)} multiline slotProps={{ htmlInput: { maxLength: 2000 } }} />
      <Button type="submit" variant="outlined" disabled={busy}>{busy ? 'Checking…' : 'Preview changes'}</Button>
      {error && <Alert severity="error">{error}</Alert>}
      {result && <Alert severity="info"><Typography>Preview only. Changes have not been saved.</Typography>
        <pre style={{ whiteSpace: 'pre-wrap' }}>{result.diff || 'No report changes.'}</pre></Alert>}
    </Stack>
  );
}

function ReportEditor({ url, report, onSaved }: { url: string; report: Report; onSaved: (revision: string) => void }) {
  const [draft, setDraft] = useState(report);
  const [reason, setReason] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError('');
    try {
      const result = await ownerAction(`${url}/edit`, { report: draft, change_reason: reason });
      onSaved(result.revision_sha);
    } catch (error) {
      setError(error instanceof Error ? error.message : 'Changes could not be saved.');
    } finally {
      setBusy(false);
    }
  }

  return <Stack component="form" spacing={2} onSubmit={save}>
    <Typography variant="h3">Edit editorial</Typography>
    <Typography>Saving creates a private revision for independent review and approval.</Typography>
    <TextField required label="Headline" value={draft.title}
      onChange={e => setDraft({ ...draft, title: e.target.value })} />
    <TextField required label="Public byline" value={draft.public_byline ?? ''}
      slotProps={{ htmlInput: { maxLength: 160 } }} onChange={e => setDraft({ ...draft, public_byline: e.target.value })} />
    <TextField required multiline label="Summary" value={draft.summary.text}
      onChange={e => setDraft({ ...draft, summary: { ...draft.summary, text: e.target.value } })} />
    {draft.sections.map((section, index) => <Stack key={index} spacing={1}>
      <TextField required label={`Section ${index + 1} heading`} value={section.heading} onChange={e => {
        const sections = [...draft.sections];
        sections[index] = { ...section, heading: e.target.value };
        setDraft({ ...draft, sections });
      }} />
      {section.paragraphs.map((paragraph, position) => <TextField key={position} required multiline
        label={`Section ${index + 1}, paragraph ${position + 1}`} value={paragraph.text}
        helperText={`Sources ${paragraph.citations.join(', ')}`} onChange={e => {
          const paragraphs = [...section.paragraphs];
          paragraphs[position] = { ...paragraph, text: e.target.value };
          const sections = [...draft.sections];
          sections[index] = { ...section, paragraphs };
          setDraft({ ...draft, sections });
        }} />)}
    </Stack>)}
    <details><summary>Edit source titles and URLs</summary>
      <Stack spacing={1} sx={{ mt: 1 }}>
        {draft.sources.map((source, index) => <Stack key={index} spacing={1}>
          <TextField required label={`Source ${index + 1} title`} value={source.title} onChange={e => {
            const sources = [...draft.sources];
            sources[index] = { ...source, title: e.target.value };
            setDraft({ ...draft, sources });
          }} />
          <TextField required type="url" label={`Source ${index + 1} URL`} value={source.url} onChange={e => {
            const sources = [...draft.sources];
            sources[index] = { ...source, url: e.target.value };
            setDraft({ ...draft, sources });
          }} />
        </Stack>)}
      </Stack>
    </details>
    <TextField required multiline label="What changed?" value={reason} onChange={e => setReason(e.target.value)}
      slotProps={{ htmlInput: { maxLength: 1000 } }} />
    <Button variant="contained" type="submit" disabled={busy}>Save for review</Button>
    {error && <Alert severity="error">{error}</Alert>}
  </Stack>;
}

function publicationTime(value: string) {
  return new Date(value).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' });
}

function EditorialList({ items, serving }: { items: Row[]; serving: boolean }) {
  return <section>
    <Typography variant="h2">{serving ? 'Published' : 'Drafts'}</Typography>
    {items.length ? <ul>{items.map(item => <li key={item.revision_sha}>
      <Link to={`/editorial/events/${item.slug}/${item.revision_sha}`}>{item.title}</Link>
      {item.byline && ` · ${item.byline}`}
      {serving && item.published_at && ` · ${new Date(item.published_at).toLocaleDateString()}`}
      {!serving && (item.publish_at ? ` · Scheduled for ${publicationTime(item.publish_at)}` : item.review_decision === 'pass' ? ' · Independently reviewed'
        : item.review_decision === 'hold' ? ' · Review hold' : ' · Awaiting review')}
    </li>)}</ul> : <Typography>{serving ? 'No published editorials.' : 'No drafts in the queue.'}</Typography>}
  </section>;
}

export default function EditorialEvents() {
  const { slug, revisionSha } = useParams();
  const navigate = useNavigate();
  const url = slug && revisionSha ? `${base}/${encodeURIComponent(slug)}/${encodeURIComponent(revisionSha)}` : base;
  const query = useQuery({ queryKey: ['editorial-events', url], queryFn: ({ signal }) => readJson(url, signal), retry: false });
  if (query.isPending) return <Typography role="status">Loading Editorial…</Typography>;
  if (query.isError) return isUnauthorized(query.error)
    ? <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view Editorial.</Alert>
    : <Alert severity="error">Editorial could not be loaded.</Alert>;
  if (!revisionSha) {
    const { items, topics, can_assign: canAssign } = query.data as { items: Row[]; topics: { slug: string; topic: string }[]; can_assign: boolean };
    return <Stack spacing={2}>
      {canAssign && <AssignTopic assigned={() => void query.refetch()} />}
      {!!topics.length && <ul aria-label="Assigned topics">{topics.map(topic => <li key={topic.slug}>{topic.topic} · Assigned to Jorge</li>)}</ul>}
      <EditorialList items={items.filter(item => !item.serving)} serving={false} />
      <EditorialList items={items.filter(item => item.serving)} serving />
    </Stack>;
  }
  const revision = query.data as Revision;
  return <Stack spacing={2}>
    <Link to="/editorial/events">Editorial queue</Link>
    <Typography variant="h2">{revision.report.title}</Typography>
    <Typography>Revision {revisionSha}</Typography>
    <Typography>{revision.review ? `Independent review: ${revision.review.decision} · ${revision.review.rationale}` : 'Awaiting independent review'}</Typography>
    <Typography>Public byline: {String(revision.report.public_byline || 'SemperVigil Events')}</Typography>
    {revision.serving?.revision_sha === revisionSha && <Typography>Serving revision</Typography>}
    {revision.owner_approved && revision.serving?.revision_sha !== revisionSha && <Alert severity="info">{revision.publish_at
      ? `Owner approved. Scheduled for ${publicationTime(revision.publish_at)}.`
      : 'Owner approved. Awaiting publication.'}</Alert>}
    {revision.publication_approval_available && <OwnerConfirmation key={revisionSha} url={url} revisionSha={revisionSha} confirmed={() => void query.refetch()} />}
    <Typography>{revision.report.summary.text}</Typography>
    {revision.report.sections.map((section, index) => <section key={index}>
      <Typography variant="h3">{section.heading}</Typography>
      {section.paragraphs.map((paragraph, index) => <p key={index}>{paragraph.text} [{paragraph.citations.join(', ')}]</p>)}
    </section>)}
    <details><summary>Sources</summary><ol>{revision.report.sources.map((source, index) =>
      <li key={index}><a href={source.url} target="_blank" rel="noreferrer">{source.title}</a></li>)}</ol></details>
    <details><summary>Complete revision data</summary><pre style={{ whiteSpace: 'pre-wrap' }}>{JSON.stringify(revision.report, null, 2)}</pre></details>
    {revision.can_edit && <details><summary>Edit editorial</summary>
      <ReportEditor key={revisionSha} url={url} report={revision.report}
        onSaved={saved => navigate(`/editorial/events/${slug}/${saved}`)} />
    </details>}
    {revision.current_revision && !revision.can_edit && revision.current_revision !== revisionSha &&
      <Link to={`/editorial/events/${slug}/${revision.current_revision}`}>Open current draft to edit</Link>}
    {!revision.current_revision && <Replacement key={revisionSha} url={url} revision={revision} />}
  </Stack>;
}
