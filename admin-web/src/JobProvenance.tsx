import { Alert, Button, Paper, Table, TableBody, TableCell, TableHead, TableRow, Typography } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { isForbidden, isNotFound, isUnauthorized, loginPath, readJson } from './providers';

type Revision = {
  route: string;
  revision_id: string | null;
  input_sha256: string | null;
};

type Provenance = {
  status: string | null;
  revisions: Revision[];
};

function optionalText(value: unknown): string | null {
  if (value == null || value === '') return null;
  if (typeof value !== 'string') throw new Error('Invalid job provenance field');
  return value;
}

async function getProvenance(id: string, signal: AbortSignal): Promise<Provenance> {
  const result = await readJson(`/api/v1/admin-workspace/inference-config/jobs/${encodeURIComponent(id)}`, signal);
  if (!result || typeof result !== 'object' || !('id' in result) || result.id !== id ||
      !('revisions' in result) || !Array.isArray(result.revisions)) {
    throw new Error('Invalid job provenance response');
  }
  return {
    status: optionalText('status' in result ? result.status : undefined),
    revisions: result.revisions.map((pin: unknown) => {
      if (!pin || typeof pin !== 'object' || !('route' in pin) || typeof pin.route !== 'string') {
        throw new Error('Invalid job provenance revision');
      }
      return {
        route: pin.route,
        revision_id: optionalText('revision_id' in pin ? pin.revision_id : undefined),
        input_sha256: optionalText('input_sha256' in pin ? pin.input_sha256 : undefined),
      };
    }),
  };
}

export default function JobProvenance() {
  const { id = '' } = useParams<{ id: string }>();
  const query = useQuery({
    queryKey: ['admin-workspace', 'job-provenance', id],
    queryFn: ({ signal }) => getProvenance(id, signal),
    gcTime: 0,
    retry: false,
  });

  return (
    <>
      <Link to="/">Back to Dashboard</Link>
      <Paper component="section" variant="outlined" className="panel" aria-labelledby="job-detail-heading"
        sx={{ mt: 2, overflowX: 'auto', overflowWrap: 'anywhere' }}>
        <Typography id="job-detail-heading" component="h2" variant="h2" sx={{ mb: 1.25 }}>Job {id}</Typography>
        {query.isPending && <Typography role="status">Loading job provenance…</Typography>}
        {query.isError && (
          isUnauthorized(query.error) ? (
            <Alert severity="info" action={<Button href={loginPath}>Sign in</Button>}>Sign in to view job provenance.</Alert>
          ) : isForbidden(query.error) ? (
            <Alert severity="warning">Your account does not have access to job provenance.</Alert>
          ) : isNotFound(query.error) ? (
            <Alert severity="info">This job could not be found.</Alert>
          ) : (
            <Alert severity="error" action={<Button onClick={() => void query.refetch()}>Retry</Button>}>
              Job provenance could not be loaded.
            </Alert>
          )
        )}
        {query.isSuccess && (
          <>
            <Typography sx={{ mb: 1.25 }}>Status: {query.data.status ?? 'Unavailable'}</Typography>
            {query.data.revisions.length === 0 ? <Typography>No provenance was recorded for this job.</Typography> : (
              <Table size="small" aria-label="Recorded inference provenance">
                <TableHead>
                  <TableRow>
                    <TableCell>Route</TableCell>
                    <TableCell>Input hash (SHA-256)</TableCell>
                    <TableCell>Revision</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {query.data.revisions.map(pin => (
                    <TableRow key={pin.route}>
                      <TableCell component="th" scope="row">{pin.route}</TableCell>
                      <TableCell>{pin.input_sha256 ?? 'Unavailable'}</TableCell>
                      <TableCell>{pin.revision_id ?? 'Unavailable'}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            )}
          </>
        )}
      </Paper>
    </>
  );
}
