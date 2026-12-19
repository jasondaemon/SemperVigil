import EventAgentWork from './EventAgentWork';
import { useState, type FormEvent } from 'react';
import { Alert, Button, Paper, Table, TableBody, TableCell, TableHead, TableRow, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { isForbidden, isUnauthorized, loginPath, readJson } from './providers';

type Job = {
  id: string;
  job_type: string;
  status: string;
  requested_at: string;
  queue: string | null;
  attempts: number;
  failure_category: string | null;
  has_provenance: boolean;
};

export default function RecentJobs() {
  const [filters, setFilters] = useState({ query: '', jobType: '' });
  function filter(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    setFilters({ query: String(data.get('query') || '').trim(), jobType: String(data.get('jobType') || '') });
  }
  const query = useQuery({
    queryKey: ['admin-workspace', 'recent-jobs', filters],
    queryFn: async ({ signal }) => {
      const params = new URLSearchParams();
      if (filters.query) params.set('query', filters.query);
      if (filters.jobType) params.set('job_type', filters.jobType);
      const path = '/api/v1/admin-workspace/jobs' + (params.size ? `?${params}` : '');
      const result = await readJson(path, signal) as { jobs: Job[]; job_types?: string[] };
      if (!Array.isArray(result.jobs)) throw new Error('Unexpected recent jobs response');
      return result;
    },
    retry: false,
    placeholderData: previous => previous,
  });
  return (
    <Paper component="section" variant="outlined" className="panel content-table" aria-labelledby="recent-jobs-heading"
      sx={{ gridColumn: '1 / -1', overflowX: 'auto' }}>
      <Typography id="recent-jobs-heading" variant="h2" sx={{ mb: 1.25 }}>Job history</Typography>
      <form onSubmit={filter} className="content-filters">
        <label>Search job title or ID<input name="query" type="search" maxLength={120} /></label>
        <label>Job type<select name="jobType"><option value="">All job types</option>
          {(query.data?.job_types ?? []).map(kind => <option key={kind}>{kind}</option>)}</select></label>
        <Button type="submit">Apply filters</Button>
      </form>
      <EventAgentWork period="week" showQueue={false} />
      {query.isPending && <Typography role="status">Loading recent jobs…</Typography>}
      {query.isError && (
        isUnauthorized(query.error) ? (
          <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view recent jobs.</Alert>
        ) : isForbidden(query.error) ? (
          <Alert severity="warning">Your account does not have access to recent jobs.</Alert>
        ) : (
          <Alert severity="error" action={<Button onClick={() => void query.refetch()}>Retry</Button>}>
            Recent jobs could not be loaded.
          </Alert>
        )
      )}
      {query.isSuccess && (query.data.jobs.length === 0 ? <Typography>No recent jobs.</Typography> : (
        <Table size="small" aria-labelledby="recent-jobs-heading">
          <TableHead>
            <TableRow>
              <TableCell>Job type</TableCell>
              <TableCell>Status</TableCell>
              <TableCell>Requested</TableCell>
              <TableCell>Queue</TableCell>
              <TableCell align="right">Attempts</TableCell>
              <TableCell>Failure category</TableCell>
              <TableCell>Job ID</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {query.data.jobs.map(job => (
              <TableRow key={job.id}>
                <TableCell component="th" scope="row">{job.job_type}</TableCell>
                <TableCell>{job.status}</TableCell>
                <TableCell>{job.requested_at}</TableCell>
                <TableCell>{job.queue ?? '—'}</TableCell>
                <TableCell align="right">{job.attempts}</TableCell>
                <TableCell>{job.failure_category?.replaceAll('_', ' ') ?? '—'}</TableCell>
                <TableCell>
                  {job.has_provenance ? (
                    <Link to={`/jobs/${encodeURIComponent(job.id)}/show`}
                      aria-label={`View provenance for ${job.id}`}>{job.id}</Link>
                  ) : job.id}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      ))}
    </Paper>
  );
}
