import { useState } from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import { Alert, Button, Dialog, DialogActions, DialogContent, DialogTitle, Paper, Typography } from '@mui/material';
import { Link } from 'react-router-dom';
import { readJson } from './providers';
import { save } from './SystemSettings';
import { compactTimestamp } from './compactTimestamp';
import { illustrationUrl } from './illustrationUrl';

type Config = { provider: string; model: string; quality: string; size: string; paused: boolean; monthly_budget_usd: number | null; target_coverage: number };
type ImageJob = { id: string; status: string; article_id: number | null; requested_at: string;
  finished_at: string | null; error: string | null; charged_usd: string | null;
  usage: { input_tokens?: number; output_tokens?: number; duration_ms?: number } | null };
type PublishedAssignment = { article_id: number; brief_day: string | null; published_at: string };
type Asset = { id: string; article_id: number; job_id: string; subject: string; classification: string;
  reuse_restrictions: string[]; alt_text: string; prompt: string; style_version: string; model: string;
  quality: string; generated_at: string; file_path: string; mime_type: string; width: number; height: number;
  bytes: number; sha256: string; themes: string[] | null; depicted_objects: string[] | null;
  depicted_entities: string[] | null; geography: string[] | null; published_assignments: PublishedAssignment[] };
type Data = { config: Config; jobs: ImageJob[]; assets: Asset[] };

const article = (id: number | null) => id == null ? 'Unavailable' : <Link to={`/content/articles/${id}/show`}>{id}</Link>;
const when = (value: string | null) => compactTimestamp(value, 'Pending');
const publicSite = 'https://cybernews.jasondaemon.net';
const jobLabels: Record<string, string> = { queued: 'Queued', running: 'Generating', succeeded: 'Completed', failed: 'Failed', canceled: 'Canceled' };

function PublishedLinks({ assignment }: { assignment: PublishedAssignment }) {
  const { article_id: id, brief_day: day, published_at: published } = assignment;
  return <p>Published {when(published)} ET · {day && /^\d{4}-\d{2}-\d{2}$/.test(day)
    ? <a href={`${publicSite}/?day=${day}#article-${id}`}>Live article {id}</a>
    : article(id)}</p>;
}

function AssetDialog({ asset, close }: { asset: Asset | null; close: () => void }) {
  const published = asset?.published_assignments[0];
  return <Dialog open={asset !== null} onClose={close} maxWidth="md" fullWidth aria-labelledby="image-dialog-title">
    {asset && <>
      <DialogTitle id="image-dialog-title">{asset.subject}</DialogTitle>
      <DialogContent dividers sx={{ overflowWrap: 'anywhere' }}>
        {published ? <img style={{ display: 'block', maxWidth: '100%', maxHeight: '60vh', objectFit: 'contain', margin: 'auto' }}
          alt={asset.alt_text} src={illustrationUrl(published.article_id, asset.sha256)} /> : <p>Publication pending.</p>}
        {asset.published_assignments.map(assignment => <PublishedLinks key={assignment.article_id} assignment={assignment} />)}
        <details><summary>Image details</summary>
          <p>ID {asset.id} · Source article {article(asset.article_id)} · Job {asset.job_id}</p>
          <p>{asset.model} · {asset.quality} · {asset.style_version} · {when(asset.generated_at)} ET</p>
          <p>{asset.classification} · {asset.reuse_restrictions.join(', ')}</p>
          <p>{asset.file_path} · {asset.mime_type} · {asset.bytes.toLocaleString()} bytes · SHA-256 {asset.sha256}</p>
          <p>Alt text {asset.alt_text}</p>
          <p>Themes {asset.themes?.join(', ') || 'Unverified'} · Objects {asset.depicted_objects?.join(', ') || 'Unverified'} · Entities {asset.depicted_entities?.join(', ') || 'Unverified'} · Geography {asset.geography?.join(', ') || 'Unverified'}</p>
          <p>Generation prompt</p><pre style={{ whiteSpace: 'pre-wrap' }}>{asset.prompt}</pre>
        </details>
      </DialogContent>
      <DialogActions><Button autoFocus onClick={close}>Close</Button></DialogActions>
    </>}
  </Dialog>;
}

export default function Images() {
  const [selectedAsset, setSelectedAsset] = useState<Asset | null>(null);
  const state = useQuery({ queryKey: ['images'], queryFn: ({ signal }) =>
    readJson('/api/v1/admin-workspace/images', signal) as Promise<Data>, retry: false, refetchInterval: 30_000 });
  const mutation = useMutation({ mutationFn: (config: Pick<Config, 'paused' | 'monthly_budget_usd'>) =>
    save('/api/v1/admin-workspace/settings/illustrations', config), onSuccess: () => state.refetch() });
  if (state.isPending) return <p role="status">Loading images…</p>;
  if (state.isError) return <Alert severity="error" action={<Button onClick={() => void state.refetch()}>Retry</Button>}>Images could not be loaded.</Alert>;
  const { config, jobs, assets } = state.data;
  const assetsByJob = new Map(assets.map(asset => [asset.job_id, asset]));
  return <div className="content-stack">
    <Paper component="section" variant="outlined" className="panel">
      <Typography component="h2" variant="h2">Image generation settings</Typography>
      <p>{config.provider} · {config.model} · {config.quality} · {config.size}</p>
      <form onSubmit={event => {
        event.preventDefault();
        const form = new FormData(event.currentTarget);
        const cap = String(form.get('cap') ?? '');
        mutation.mutate({ paused: form.has('paused'), monthly_budget_usd: cap === '' ? null : Number(cap) });
      }}>
        <label><input name="paused" type="checkbox" defaultChecked={config.paused} /> Pause image generation</label>{' '}
        <label>Monthly limit (USD) <input name="cap" type="number" min="0.01" max="90" step="0.01"
          defaultValue={config.monthly_budget_usd ?? ''} placeholder="Deployment limit" /></label>{' '}
        <Button type="submit" disabled={mutation.isPending}>Save</Button>
      </form>
      <p>The deployment limit and shared OpenAI budget still apply. Pausing prevents new requests; a request already sent can finish.</p>
      <p>Artwork is queued for the newest {config.target_coverage} summarized stories. Stories awaiting an image stay in the compact list.</p>
      {mutation.isError && <Alert severity="error">{String(mutation.error)}</Alert>}
      {mutation.isSuccess && <p role="status">Image settings saved.</p>}
    </Paper>
    <Paper component="section" variant="outlined" className="panel content-table compact-table">
      <Typography component="h2" variant="h2">Image jobs</Typography>
      <p>Images publish automatically. An open CyberNews page checks for them about once a minute. No Hugo build is required.</p>
      <table><thead><tr><th>Job</th><th>Article</th><th>Status</th><th>Requested (ET)</th><th>Finished (ET)</th><th>API time</th><th>Input / output tokens</th><th>USD charged</th><th>Error</th></tr></thead>
        <tbody>{jobs.map(job => {
          const asset = assetsByJob.get(job.id);
          return <tr key={job.id}><td><span className="record-title" title={job.id}>{job.id}</span></td><td>{article(job.article_id)}</td><td>{jobLabels[job.status] ?? job.status}
          {asset && <> · <Button size="small" aria-label={`${asset.published_assignments.length ? 'View image' : 'Details'} for job ${job.id}`}
            onClick={() => setSelectedAsset(asset)}>{asset.published_assignments.length ? 'View image' : 'Details'}</Button></>}</td>
          <td>{when(job.requested_at)}</td><td>{when(job.finished_at)}</td>
          <td>{job.usage?.duration_ms == null ? 'Unavailable' : `${job.usage.duration_ms} ms`}</td>
          <td>{job.usage?.input_tokens ?? 'Unavailable'} / {job.usage?.output_tokens ?? 'Unavailable'}</td>
          <td>{job.charged_usd ?? 'Unavailable'}</td><td>{job.error ?? '—'}</td></tr>;
        })}</tbody></table>
      {!jobs.length && <p>No image jobs yet.</p>}
    </Paper>
    <Paper component="section" variant="outlined" className="panel">
      <Typography component="h2" variant="h2">Saved image assets</Typography>
      {assets.length > 0 && <div className="content-table compact-table" role="region" tabIndex={0} aria-label="Image assets table scroll area">
        <table aria-label="Saved image assets"><thead><tr><th>Subject</th><th>Article</th><th>Generated (ET)</th><th>Dimensions</th><th>Publication</th><th>Action</th></tr></thead>
          <tbody>{assets.map(asset => <tr key={asset.id}>
            <th scope="row"><span className="record-title" title={asset.subject}>{asset.subject}</span></th>
            <td>{article(asset.article_id)}</td><td>{when(asset.generated_at)}</td><td>{asset.width} × {asset.height}</td>
            <td>{asset.published_assignments.length ? 'Published' : 'Pending'}</td>
            <td><Button size="small" onClick={() => setSelectedAsset(asset)}
              aria-label={`${asset.published_assignments.length ? 'View image' : 'Details'}: ${asset.subject}`}>
              {asset.published_assignments.length ? 'View image' : 'Details'}
            </Button></td>
          </tr>)}</tbody>
        </table>
      </div>}
      {!assets.length && <p>No saved image assets yet.</p>}
    </Paper>
    <AssetDialog asset={selectedAsset} close={() => setSelectedAsset(null)} />
  </div>;
}
