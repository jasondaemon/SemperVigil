// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import StageUsage from './StageUsage';

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

it('shows stages and selectable time windows from recorded ledger charges', async () => {
  const usage = {
    since: '2026-12-03T12:10:00Z', until: '2026-12-04T12:10:00Z',
    totals: { calls: 2, charged_usd: '0.125010', outstanding_usd: '0.900000' },
    stages: [
      { stage: 'summary', calls: 1, charged_usd: '0.125000', outstanding_usd: '0.900000' },
      { stage: 'verify', calls: 1, charged_usd: '0.000010', outstanding_usd: '0' },
    ],
    spend_trend: { bucket: 'hour', points: [
      { stage: 'summary', at: '2026-12-03T14:00:00Z', charged_usd: '0.125000' },
      { stage: 'verify', at: '2026-12-03T14:00:00Z', charged_usd: '0.000010' },
    ] },
    calls: [], traces: [],
  };
  const fetchUsage = vi.fn().mockImplementation(async () => Response.json(usage));
  vi.stubGlobal('fetch', fetchUsage);
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><StageUsage /></MemoryRouter></QueryClientProvider>);
  const chart = await screen.findByRole('img', { name: /stacked stage spend by hour in USD/i });
  expect(within(chart).getByText('14:00')).toBeTruthy();
  expect(within(chart).getAllByText('$0.12501').length).toBeGreaterThan(0);
  const legend = screen.getByRole('list', { name: 'Chart legend' });
  expect(within(legend).getByText('summary')).toBeTruthy();
  expect(within(legend).getByText('verify')).toBeTruthy();
  const segments = chart.querySelectorAll('rect');
  expect(segments).toHaveLength(2);
  expect(segments[0].getAttribute('x')).toBe(segments[1].getAttribute('x'));
  expect(segments[0].getAttribute('y')).not.toBe(segments[1].getAttribute('y'));
  expect(segments[0].getAttribute('fill')).not.toBe(segments[1].getAttribute('fill'));
  expect(segments[1].querySelector('title')?.textContent).toBe('Dec 3 14:00 UTC · verify · $0.000010');
  expect(chart.textContent).not.toContain('$0.900000');
  fireEvent.click(screen.getByText('View exact spend values (USD)'));
  const bucket = screen.getByRole('row', { name: /Dec 3 14:00/ });
  expect(within(bucket).getByText('0.125000')).toBeTruthy();
  expect(within(bucket).getByText('0.000010')).toBeTruthy();
  fireEvent.change(screen.getByLabelText('Time window'), { target: { value: '168' } });
  await waitFor(() => expect(fetchUsage).toHaveBeenCalledWith(
    '/api/v1/admin-workspace/usage?hours=168&group_stages=true', expect.anything(),
  ));
});
