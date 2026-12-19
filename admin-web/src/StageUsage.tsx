import { useState } from 'react';
import { Alert, Button, Paper, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { isUnauthorized, loginPath, readJson } from './providers';

type Totals = { calls: number; charged_usd: string; outstanding_usd: string };
type Call = {
  id: string; stage: string; provider: string; model: string; status: string; at: string;
  charged_usd: string; outstanding_usd: string;
  usage: null | { input_tokens?: number; output_tokens?: number; cached_tokens?: number;
    reasoning_tokens?: number; input_image_tokens?: number; duration_ms?: number; job_id?: string };
};
type Trace = {
  id: string; job_id: string | null; job_type: string | null; at: string; status: string;
  job_status: string | null; duration_ms: number | null; provider: string | null; model: string | null;
  article_id: number | null; has_provenance: boolean;
};
type TokenUsage = { input_tokens: number | null; output_tokens: number | null;
  cached_tokens: number | null; reasoning_tokens: number | null };
type Illustration = {
  job_id: string; article_id: number; at: string; status: string; provider: string | null; model: string | null; attempt: number;
  generation: TokenUsage & { input_image_tokens: number | null; output_image_tokens: number | null;
    duration_ms: number | null; image_count: number | null };
  subscription_allowance: { consumed: number; unit: string } | null;
  orchestration: TokenUsage;
  output: { bytes: number | null; width: number | null; height: number | null; optimization_ms: number | null };
};
type SpendTrend = { bucket: 'minute' | 'hour' | 'day'; points: { stage: string; at: string; charged_usd: string }[] };
type Usage = { since: string; until: string; spend_trend?: SpendTrend; totals: Totals; stages: (Totals & { stage: string })[]; calls: Call[]; traces: Trace[];
  illustrations?: { available: boolean; jobs: Illustration[] } };

const stageLabels: Record<string, string> = {
  article_metadata_publish: 'Article metadata extraction',
  'article_metadata_publish:incident_review': 'Article metadata incident review',
  article_metadata_eval: 'Article metadata evaluation',
  'article_metadata_eval:incident_review': 'Article metadata evaluation incident review',
  'issue25-private-summary': 'Private summary validation',
};
const formatDate = (date: string) => new Date(date).toLocaleString();
const metric = (value: number | null, unit = '') => value === null ? 'Not reported' : `${value.toLocaleString()}${unit}`;

const dollars = new Intl.NumberFormat('en-US', {
  style: 'currency', currency: 'USD', maximumFractionDigits: 8,
});
const spendStageName = (stage: string) => stageLabels[stage] ?? stage.replace(/_/g, ' ');
function spendColor(stage: string) {
  const hash = Array.from(stage).reduce((value, char) => Math.imul(31, value) + char.charCodeAt(0) | 0, 0);
  return `hsl(${(hash >>> 0) % 360} 58% 42%)`;
}

function SpendChart({ data }: { data: Usage }) {
  const trend = data.spend_trend;
  if (!trend) return <p>Spend history is unavailable.</p>;
  const stages = [...new Set(trend.points.filter(point => Number(point.charged_usd) > 0)
    .map(point => point.stage))].sort();
  if (!stages.length) return <p>No recorded OpenAI API charges in this window.</p>;

  const step = { minute: 60_000, hour: 3_600_000, day: 86_400_000 }[trend.bucket];
  const start = Math.floor(Date.parse(data.since) / step) * step;
  const end = Date.parse(data.until);
  const points = new Map(trend.points.map(point => [`${Date.parse(point.at)}/${point.stage}`, point.charged_usd]));
  const rows = [];
  for (let at = start; at < end; at += step) {
    const segments = stages.map(stage => ({ stage, cost: points.get(`${at}/${stage}`) ?? '0' }));
    rows.push({ at, segments, total: segments.reduce((sum, item) => sum + Number(item.cost), 0) });
  }
  const peak = Math.max(...rows.map(row => row.total));
  const date = new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric' });
  const time = new Intl.DateTimeFormat('en-US', {
    timeZone: 'UTC', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
  });
  const bucketLabel = (at: number) => date.format(at) + (trend.bucket === 'day' ? '' : ` ${time.format(at)}`);
  const left = 98;
  const barStep = 76;
  const top = 28;
  const baseline = 180;
  const width = left + Math.max(rows.length, 1) * barStep + 8;
  const heightOf = (value: number) => (baseline - top) * value / peak;

  return <Paper component="section" variant="outlined" className="panel content-table" sx={{ minWidth: 0 }}>
    <Typography component="h2" variant="h2">OpenAI API spend over time</Typography>
    <p>Recorded USD by call creation time ({trend.bucket}, UTC). The first and last buckets can be partial. Reservations, tokens, and subscription usage are separate.</p>
    <ul aria-label="Chart legend" style={{ display: 'flex', flexWrap: 'wrap', gap: '0.4rem 1.25rem', listStyle: 'none', padding: 0 }}>
      {stages.map(stage => <li key={stage}><span aria-hidden="true"
        style={{ display: 'inline-block', width: '0.85em', height: '0.85em', marginRight: '0.35em', background: spendColor(stage) }} />
        {spendStageName(stage)}</li>)}
    </ul>
    <div style={{ overflowX: 'auto' }} tabIndex={0} role="region" aria-label="Scrollable spend chart">
      <svg width={width} height={230} role="img" aria-label={`Stacked stage spend by ${trend.bucket} in USD. Exact values follow.`}
        fontSize={12} fill="currentColor">
        <text x={4} y={14}>USD</text>
        {[0, 0.25, 0.5, 0.75, 1].map(fraction => {
          const y = baseline - heightOf(peak * fraction);
          return <g key={fraction}><line x1={left} x2={width - 8} y1={y} y2={y} stroke="currentColor" opacity={0.22} />
            <text x={left - 6} y={y + 4} textAnchor="end">{dollars.format(peak * fraction)}</text></g>;
        })}
        {rows.map(({ at, segments, total }, index) => {
          const x = left + (index + 0.5) * barStep;
          let y = baseline;
          return <g key={at}>
            <title>{`${bucketLabel(at)} UTC · Total ${dollars.format(total)}`}</title>
            {segments.map(({ stage, cost }) => {
              if (Number(cost) === 0) return null;
              const height = heightOf(Number(cost));
              y -= height;
              return <rect key={stage} x={x - 22} y={y} width={44} height={height} fill={spendColor(stage)}>
                <title>{`${bucketLabel(at)} UTC · ${spendStageName(stage)} · $${cost}`}</title>
              </rect>;
            })}
            {total > 0 && <text x={x} y={y - 6} textAnchor="middle">{dollars.format(total)}</text>}
            <text x={x} y={baseline + 17} textAnchor="middle">{date.format(at)}</text>
            {trend.bucket !== 'day' && <text x={x} y={baseline + 33} textAnchor="middle">{time.format(at)}</text>}
          </g>;
        })}
      </svg>
    </div>
    <details>
      <summary>View exact spend values (USD)</summary>
      <div style={{ overflowX: 'auto' }}>
        <table>
          <thead><tr><th scope="col">Bucket start (UTC)</th><th scope="col">Total charged</th>
            {stages.map(stage => <th key={stage} scope="col">{spendStageName(stage)}</th>)}</tr></thead>
          <tbody>{rows.map(({ at, segments, total }) => <tr key={at}>
            <th scope="row"><time dateTime={new Date(at).toISOString()}>{bucketLabel(at)}</time></th>
            <td>{dollars.format(total)}</td>
            {segments.map(({ stage, cost }) => <td key={stage}>{cost}</td>)}
          </tr>)}</tbody>
        </table>
      </div>
    </details>
  </Paper>;
}

function Tokens({ usage }: { usage: TokenUsage }) {
  return <>
    <div>Input: {metric(usage.input_tokens)}</div><div>Output: {metric(usage.output_tokens)}</div>
    <div>Cached: {metric(usage.cached_tokens)}</div><div>Reasoning: {metric(usage.reasoning_tokens)}</div>
  </>;
}

function IllustrationJobs({ data }: { data: Usage['illustrations'] }) {
  const jobs = data?.jobs ?? [];
  const reportedImages = jobs.filter(job => job.generation.image_count != null);
  return <Paper component="section" variant="outlined" className="panel content-table" sx={{ overflowX: 'auto' }}>
    <Typography component="h2" variant="h2">Editorial illustrations</Typography>
    <p>Codex subscription allowance and image generation are reported separately from the OpenAI API budget.</p>
    {!data?.available ? <p>Illustrator job data is unavailable.</p> : !data.jobs.length
      ? <p>No illustration jobs in this window.</p>
      : <>
      <p>{jobs.length} attempts shown · {jobs.filter(job => job.attempt > 1).length} retries · Images generated: {
        reportedImages.length
          ? `${reportedImages.reduce((sum, job) => sum + (job.generation.image_count ?? 0), 0)} reported across ${reportedImages.length} attempts`
          : 'Not reported'
      }</p>
      <table>
        <thead><tr><th scope="col">Time</th><th scope="col">Job / article</th><th scope="col">Status</th>
          <th scope="col">Provider / model</th><th scope="col">Image generation tokens</th>
          <th scope="col">Codex allowance used</th><th scope="col">Orchestration text tokens</th>
          <th scope="col">Output / optimization</th></tr></thead>
        <tbody>{data.jobs.map(job => <tr key={job.job_id}>
          <td>{formatDate(job.at)}</td>
          <td><div>{job.job_id}</div><Link to={`/content/articles/${job.article_id}/show`}>Article {job.article_id}</Link></td>
          <td>{job.status}<div>Attempt {job.attempt}{job.attempt > 1 ? ' (retry)' : ''}</div></td>
          <td>{job.provider ?? 'Not reported'} / {job.model ?? 'Not reported'}</td>
          <td><Tokens usage={job.generation} /><div>Image input: {metric(job.generation.input_image_tokens)}</div>
            <div>Image output: {metric(job.generation.output_image_tokens)}</div>
            <div>Images generated: {metric(job.generation.image_count)}</div>
            <div>Generation time: {metric(job.generation.duration_ms, ' ms')}</div></td>
          <td>{job.subscription_allowance == null ? 'Not reported'
            : `${job.subscription_allowance.consumed.toLocaleString()} ${job.subscription_allowance.unit}`}</td>
          <td><Tokens usage={job.orchestration} /></td>
          <td><div>{metric(job.output.bytes, ' bytes')}</div>
            {job.output.width !== null && job.output.height !== null && <div>{job.output.width} × {job.output.height} px</div>}
            <div>Optimization time: {metric(job.output.optimization_ms, ' ms')}</div></td>
        </tr>)}</tbody>
      </table></>}
  </Paper>;
}

export default function StageUsage() {
  const [hours, setHours] = useState('24');
  const usage = useQuery({
    queryKey: ['admin-workspace', 'usage', hours],
    queryFn: ({ signal }) => readJson(`/api/v1/admin-workspace/usage?hours=${hours}&group_stages=true`, signal) as Promise<Usage>,
    retry: false,
  });
  return <div className="content-stack">
    <label>Time window <select value={hours} onChange={event => setHours(event.target.value)}>
      <option value="1">Last hour</option><option value="24">Last 24 hours</option>
      <option value="168">Last 7 days</option><option value="720">Last 30 days</option>
    </select></label>
    {usage.isPending && <Typography role="status">Loading usage…</Typography>}
    {usage.isError && (isUnauthorized(usage.error)
      ? <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view usage.</Alert>
      : <Alert severity="error" action={<Button onClick={() => void usage.refetch()}>Retry</Button>}>Usage could not be loaded.</Alert>)}
    {usage.data && <>
      <SpendChart data={usage.data} />
      <Paper component="section" variant="outlined" className="panel content-table">
        <Typography component="h2" variant="h2">OpenAI budget ledger</Typography>
        <p>{usage.data.totals.calls} calls · ${usage.data.totals.charged_usd} USD charged · ${usage.data.totals.outstanding_usd} USD outstanding</p>
        <table>
          <thead><tr><th scope="col">Stage</th><th scope="col">Calls</th><th scope="col">Charged USD</th><th scope="col">Outstanding USD</th></tr></thead>
          <tbody>{usage.data.stages.map(stage => <tr key={stage.stage}><th scope="row">{stageLabels[stage.stage] ?? stage.stage}</th>
            <td>{stage.calls}</td><td>{stage.charged_usd}</td><td>{stage.outstanding_usd}</td></tr>)}</tbody>
        </table>
        {!usage.data.stages.length && <p>No ledger calls in this window.</p>}
      </Paper>
      <Paper component="section" variant="outlined" className="panel content-table">
        <details>
          <Typography component="summary" variant="h2">Latest budget calls ({usage.data.calls.length})</Typography>
          <table>
            <thead><tr><th scope="col">Time</th><th scope="col">Stage</th><th scope="col">Provider</th>
              <th scope="col">Model</th><th scope="col">Status</th><th scope="col">Charged USD</th>
              <th scope="col">Input tokens</th><th scope="col">Output tokens</th>
              <th scope="col">Cached tokens</th><th scope="col">Reasoning tokens</th>
              <th scope="col">Duration</th><th scope="col">Job ID</th><th scope="col">Call ID</th></tr></thead>
            <tbody>{usage.data.calls.map(call => <tr key={call.id}><td>{formatDate(call.at)}</td>
              <td>{call.stage}</td><td>{call.provider}</td><td>{call.model}</td><td>{call.status}</td>
              <td>{call.stage === 'article_illustration' && call.status === 'reserved' ? 'Pending' : call.charged_usd}</td>
              <td>{call.usage?.input_tokens ?? 'Unavailable'}{call.usage?.input_image_tokens != null &&
                <div>{call.usage.input_image_tokens} image</div>}</td><td>{call.usage?.output_tokens ?? 'Unavailable'}</td>
              <td>{call.usage?.cached_tokens ?? 'Unavailable'}</td><td>{call.usage?.reasoning_tokens ?? 'Unavailable'}</td>
              <td>{call.usage?.duration_ms == null ? 'Unavailable' : `${call.usage.duration_ms} ms`}</td>
              <td>{call.usage?.job_id ?? 'Unavailable'}</td><td>{call.id}</td></tr>)}</tbody>
          </table>
          {!usage.data.calls.length && <p>No recent calls in this window.</p>}
        </details>
      </Paper>
      <Paper component="section" variant="outlined" className="panel content-table">
        <details>
          <Typography component="summary" variant="h2">Latest inference traces ({usage.data.traces.length})</Typography>
          <p>Job traces record latency. Historical tokens and per-job charges are unavailable.</p>
          <table>
            <thead><tr><th scope="col">Time</th><th scope="col">Job type</th><th scope="col">Provider</th>
              <th scope="col">Model</th><th scope="col">Run status</th><th scope="col">Job status</th>
              <th scope="col">Duration</th><th scope="col">Article</th><th scope="col">Job</th></tr></thead>
            <tbody>{usage.data.traces.map(trace => <tr key={trace.id}><td>{formatDate(trace.at)}</td>
              <td>{trace.job_type ?? 'Unavailable'}</td><td>{trace.provider ?? 'Unavailable'}</td>
              <td>{trace.model ?? 'Unavailable'}</td><td>{trace.status}</td><td>{trace.job_status ?? 'Unavailable'}</td>
              <td>{trace.duration_ms === null ? 'Unavailable' : `${trace.duration_ms} ms`}</td>
              <td>{trace.article_id ?? 'Unavailable'}</td>
              <td>{trace.job_id && trace.has_provenance
                ? <Link to={`/jobs/${encodeURIComponent(trace.job_id)}/show`}>{trace.job_id}</Link>
                : trace.job_id ?? 'Unavailable'}</td></tr>)}</tbody>
          </table>
          {!usage.data.traces.length && <p>No inference traces in this window.</p>}
        </details>
      </Paper>
      <IllustrationJobs data={usage.data.illustrations} />
    </>}
  </div>;
}
