import { useQuery } from '@tanstack/react-query';
import { Typography } from '@mui/material';
import { readJson, type OverviewPeriod } from './providers';

type AgentWork = {
  queue: { agent: string; work: string; pending: number }[];
  history: { id: string; agent: string; work: string; decision: string; at: string }[];
};

export default function EventAgentWork({ period = 'today', showQueue = true }:
  { period?: OverviewPeriod; showQueue?: boolean }) {
  const query = useQuery({
    queryKey: ['admin-workspace', 'event-agent-work', period],
    queryFn: async ({ signal }) => {
      const result = await readJson(`/api/v1/admin-workspace/event-agent-work?period=${period}`, signal) as AgentWork;
      if (!Array.isArray(result?.queue) || !Array.isArray(result?.history)) {
        throw new Error('Unexpected Events agent work response');
      }
      return result;
    },
    refetchInterval: 15000,
    retry: false,
  });
  return <section aria-label="Events agent work">
    <Typography component="h3" variant="h2" sx={{ mt: 2 }}>Events agents</Typography>
    {query.isPending ? <p role="status">Loading agent work…</p> : query.isError ? <p>Agent work is unavailable.</p> : <>
      {showQueue && <>
        <table aria-label="Events agent queue">
          <thead><tr><th>Agent</th><th>Work</th><th>Pending now</th></tr></thead>
          <tbody>{query.data.queue.map(row => <tr key={row.work}>
            <th scope="row">{row.agent}</th><td>{row.work}</td><td>{row.pending.toLocaleString()}</td>
          </tr>)}</tbody>
        </table>
      </>}
      <Typography component="h4" variant="h2" sx={{ mt: 2 }}>Agent history</Typography>
      {query.data.history.length ? <table aria-label="Events agent history">
        <thead><tr><th>Agent</th><th>Work</th><th>Outcome</th><th>Recorded (UTC)</th></tr></thead>
        <tbody>{query.data.history.map(row => <tr key={row.id}>
          <th scope="row">{row.agent}</th><td>{row.work}</td><td>{row.decision}</td><td>{row.at}</td>
        </tr>)}</tbody>
      </table> : <p>No recorded decisions in this window.</p>}
    </>}
  </section>;
}
