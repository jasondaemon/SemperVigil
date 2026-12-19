import EventAgentWork from './EventAgentWork';
import { useContext, useState } from 'react';
import { Alert, Button, Paper, Stack, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { DataProviderContext } from 'ra-core';
import { Link } from 'react-router-dom';
import { isForbidden, isUnauthorized, loginPath, type OverviewPeriod, type WorkspaceDataProvider } from './providers';

const periods: Record<OverviewPeriod, string> = { all: 'All time', week: 'This week', today: 'Today', hour: 'Last hour' };
const jobLabels: Record<string, string> = {
  article_metadata_publish: 'Article metadata',
  cve_enrich_llm: 'CVE enrichment',
  cve_enrich_threat_actors: 'CVE threat-actor enrichment',
  summarize_article_llm: 'Article summaries',
};

export default function Dashboard() {
  // Keep the sign-in decision on this screen; React-admin's proxy redirects on 401.
  const provider = useContext(DataProviderContext) as WorkspaceDataProvider;
  const [period, setPeriod] = useState<OverviewPeriod>('today');
  const overview = useQuery({
    queryKey: ['admin-workspace', 'overview', period],
    queryFn: ({ signal }) => provider.getOverview(signal, period),
    refetchInterval: 15000,
    retry: false,
  });
  const missingSummaries = useQuery({
    queryKey: ['admin-workspace', 'missing-article-summaries'],
    enabled: overview.isSuccess,
    queryFn: ({ signal }) => provider.getSummaryCoverage(signal),
    refetchInterval: 15000,
    retry: false,
  });

  if (overview.isPending) {
    return <Typography role="status">Loading dashboard…</Typography>;
  }
  if (overview.isError) {
    if (isUnauthorized(overview.error)) {
      return (
        <Alert severity="info" action={<Button href={loginPath} color="inherit">Sign in</Button>}>
          Sign in to view the dashboard.
        </Alert>
      );
    }
    if (isForbidden(overview.error)) {
      return <Alert severity="warning">Your account does not have access to the dashboard.</Alert>;
    }
    return (
      <Alert
        severity="error"
        action={
          <Button color="inherit" disabled={overview.isFetching} onClick={() => void overview.refetch()}>
            Retry
          </Button>
        }
      >
        The dashboard could not be loaded.
      </Alert>
    );
  }

  const { jobs, publishing, queues = [], active = [], queue_history: history = [] } = overview.data;
  const statuses = jobs.map(job => job.status);
  const totalInBucket = (counts: Record<string, number>) => Object.values(counts).reduce((sum, count) => sum + count, 0);
  const chartMax = history.reduce((max, { counts }) => Math.max(max, totalInBucket(counts)), 1);
  return (
    <>
    <Stack direction="row" spacing={1} useFlexGap flexWrap="wrap" sx={{ mb: 2 }} role="group" aria-label="Dashboard time range (UTC)">
      {(Object.keys(periods) as OverviewPeriod[]).map(key => <Button key={key} aria-pressed={key === period}
        variant={key === period ? 'contained' : 'outlined'} onClick={() => setPeriod(key)}>{periods[key]}</Button>)}
    </Stack>
    <div className="dashboard-grid">
      <Paper component="section" variant="outlined" className="panel" aria-labelledby="job-heading">
        <Typography id="job-heading" variant="h2" sx={{ mb: 1.25 }}>Jobs by status</Typography>
        {jobs.length === 0 ? (
          <Typography color="text.secondary">No job counts available.</Typography>
        ) : (
          <dl className="job-counts">
            {jobs.map(({ status, count }, index) => (
              <div key={index}>
                <dt>{status}</dt>
                <dd>{count.toLocaleString()}</dd>
              </div>
            ))}
          </dl>
        )}
      </Paper>
      <Paper component="section" variant="outlined" className="panel" aria-labelledby="publishing-heading">
        <Typography id="publishing-heading" variant="h2" sx={{ mb: 1.25 }}>Latest publishing job</Typography>
        {publishing.latest_job_status === null ? (
          <Typography color="text.secondary">No publishing job status available.</Typography>
        ) : (
          <Typography>{publishing.latest_job_status}{publishing.latest_job_at && <> · {publishing.latest_job_at}</>}</Typography>
        )}
      </Paper>
      <Paper component="section" variant="outlined" className="panel" aria-labelledby="coverage-heading">
        <Typography id="coverage-heading" variant="h2" sx={{ mb: 1.25 }}>Article processing</Typography>
        {missingSummaries.isPending ? (
          <Typography role="status">Loading article counts…</Typography>
        ) : missingSummaries.isError ? (
          <Typography color="text.secondary">Article counts are unavailable.</Typography>
        ) : (
          <Stack spacing={0.5}>
            <Link to="/content/articles?summary_scope=actionable">
              Missing summaries ({missingSummaries.data.actionable.toLocaleString()})
            </Link>
            <Typography variant="body2" color="text.secondary">
              Includes unsuppressed articles with full fetched text or ingested since midnight UTC seven days ago.
            </Typography>
            <Link to="/content/articles?summary_scope=historical">
              Historical or excluded missing ({missingSummaries.data.historical.toLocaleString()})
            </Link>
            <Link to="/content/articles?summary_scope=all">
              All missing ({missingSummaries.data.all.toLocaleString()})
            </Link>
          </Stack>
        )}
      </Paper>
      <Paper component="section" variant="outlined" className="panel content-table" sx={{ gridColumn: '1 / -1' }}>
        <Typography component="h2" variant="h2">State of system</Typography>
        <Typography color="text.secondary">Queue activity and claimed jobs requested in the selected UTC window.</Typography>
        {queues.length ? <table aria-label="Worker queue activity"><thead><tr><th>Queue</th><th>Backlog</th><th>Running</th><th>Last successful job</th></tr></thead>
          <tbody>{queues.map(queue => <tr key={queue.name}><th scope="row">{queue.name}</th><td>
            {queue.backlog.toLocaleString()}
            {!!queue.backlog_by_type?.length && <details>
              <summary aria-label={`Queued job types for ${queue.name}`}>By job type</summary>
              <dl className="job-counts">
                {queue.backlog_by_type.map(({ job_type, count }) => <div key={job_type}>
                  <dt>{jobLabels[job_type] ?? job_type}</dt><dd>{count.toLocaleString()}</dd>
                </div>)}
              </dl>
            </details>}
          </td>
            <td>{queue.running}</td><td>{queue.last_success ?? '—'}</td></tr>)}</tbody></table> : <p>No queue activity recorded.</p>}
        <Typography component="h3" variant="h2" sx={{ mt: 2 }}>Active work</Typography>
        {active.length ? <table aria-label="Active work"><thead><tr><th>Worker</th><th>Queue</th><th>Job</th><th>Started</th></tr></thead>
          <tbody>{active.map(job => <tr key={job.id}><td>{job.worker ?? '—'}</td><td>{job.queue ?? '—'}</td>
            <td>{job.job_type}</td><td>{job.started_at ?? '—'}</td></tr>)}</tbody></table> :
          <p>{period === 'all' ? 'No jobs running.' : 'No running jobs were requested in this window.'}</p>}
        <EventAgentWork period={period} />
        <Typography component="h3" variant="h2" sx={{ mt: 2 }}>Queue history</Typography>
        <Typography color="text.secondary">Jobs grouped by UTC request time and current status.</Typography>
        {history.length ? <table aria-label="Queue history">
          <thead><tr><th scope="col">Requested (UTC)</th><th scope="col">Total</th>
            {statuses.map(status => <th key={status} scope="col">{status}</th>)}</tr></thead>
          <tbody>{history.map(({ bucket, counts }) => {
            const total = totalInBucket(counts);
            return <tr key={bucket}><th scope="row">{bucket.replace('T', ' ')}</th>
              <td><meter aria-hidden="true" value={total} max={chartMax} /> {total.toLocaleString()}</td>
              {statuses.map(status => <td key={status}>{(counts[status] ?? 0).toLocaleString()}</td>)}</tr>;
          })}</tbody>
        </table> : <p>No job history for this window.</p>}
        <Link to="/dashboard/jobs">Recent jobs</Link>
      </Paper>
    </div>
    </>
  );
}
