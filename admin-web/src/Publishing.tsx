import { Alert, Button, Paper, Table, TableBody, TableCell, TableHead, TableRow, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { compactTimestamp } from './compactTimestamp';
import { isUnauthorized, loginPath, readJson } from './providers';

type Build = { id: string; status: string; requested_at: string; finished_at: string | null };

export default function Publishing() {
  const query = useQuery({
    queryKey: ['admin-workspace', 'publishing'],
    queryFn: async ({ signal }) => {
      const result = await readJson('/api/v1/admin-workspace/publishing', signal) as { builds: Build[] };
      if (!Array.isArray(result.builds)) throw new Error('Unexpected publishing response');
      return result.builds;
    },
    retry: false,
  });
  if (query.isPending) return <Typography role="status">Loading Hugo builds…</Typography>;
  if (query.isError) {
    if (isUnauthorized(query.error)) return <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view Hugo builds.</Alert>;
    return <Alert severity="error" action={<Button onClick={() => void query.refetch()}>Retry</Button>}>Hugo builds could not be loaded.</Alert>;
  }
  return (
    <Paper component="section" variant="outlined" className="panel" aria-labelledby="build-heading" sx={{ overflowX: 'auto' }}>
      <Typography id="build-heading" variant="h2" sx={{ mb: 1.25 }}>Recent Hugo builds</Typography>
      {query.data.length === 0 ? <Typography>No Hugo builds have been recorded.</Typography> : (
        <Table size="small" aria-label="Recent Hugo builds">
          <TableHead><TableRow><TableCell>Status</TableCell><TableCell>Requested (ET)</TableCell><TableCell>Finished (ET)</TableCell><TableCell>Job ID</TableCell></TableRow></TableHead>
          <TableBody>{query.data.map(build => (
            <TableRow key={build.id}><TableCell>{build.status}</TableCell><TableCell>{compactTimestamp(build.requested_at)}</TableCell><TableCell>{compactTimestamp(build.finished_at, 'Pending')}</TableCell><TableCell>{build.id}</TableCell></TableRow>
          ))}</TableBody>
        </Table>
      )}
    </Paper>
  );
}
