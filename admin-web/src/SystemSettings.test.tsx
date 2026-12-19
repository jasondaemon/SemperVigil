// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { CveSettings, Sources } from './SystemSettings';

const sources = '/api/v1/admin-workspace/settings/sources';
const sourceList = sources + '?page=1&page_size=25';
const cve = '/api/v1/admin-workspace/settings/cve';
const session = '/auth/oidc/session';

function mockServer(routes: Record<string, unknown>) {
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    const key = init?.method ? `${init.method} ${url}` : url;
    if (!Object.hasOwn(routes, key)) throw new Error(`Unexpected fetch ${key}`);
    const value = routes[key];
    return value instanceof Response ? value : Response.json(value);
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

it('shows why a source is paused and tests acquisition before a separate resume', async () => {
  const endpoint = `${sources}/news%2Ffeed`;
  const fetchMock = mockServer({
    [sourceList]: { total: 2, sources: [{ ...source, enabled: false, paused_reason: 'auto_pause:error_streak:5',
      tactics: [{ kind: 'rss', enabled: true, priority: 100 }] }] },
    [session]: { csrf_token: 'oidc-token' },
    [`POST ${endpoint}/test`]: { status: 'ok', http_status: 200, found_count: 7, accepted_count: 2,
      extraction_samples: [{ char_count: 1200, passed_min_chars: true }] },
    [`POST ${endpoint}/resume`]: { status: 'ok' },
  });
  render(<Sources />);
  expect(await screen.findByText('auto_pause:error_streak:5')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: 'Details for Daily news' }));
  fireEvent.click(screen.getByRole('button', { name: 'Test acquisition' }));
  expect(await screen.findByText(/HTTP 200.*7 found.*2 would accept.*1\/1 body samples passed/)).toBeTruthy();
  expect(fetchMock.mock.calls.some(([url]) => url.endsWith('/resume'))).toBe(false);
  fireEvent.click(screen.getByRole('button', { name: 'Resume source' }));
  expect(await screen.findByText('Source resumed.')).toBeTruthy();
  expect(screen.queryByText('auto_pause:error_streak:5')).toBeNull();
  expect(fetchMock).toHaveBeenLastCalledWith(`${endpoint}/resume`, expect.objectContaining({
    method: 'POST', headers: expect.objectContaining({ 'X-CSRF-Token': 'oidc-token' }),
  }));
});

const source = {
  id: 'news/feed', name: 'Daily news', kind: 'rss', url: 'https://example.org/feed',
  enabled: true, interval_minutes: 90, tags: ['news'],
};

it('shows one row per source and expands only the selected source', async () => {
  mockServer({ [sourceList]: { total: 2, sources: [source, { ...source, id: 'second', name: 'Second source' }] } });
  render(<Sources />);
  const first = await screen.findByRole('button', { name: 'Details for Daily news' });
  const second = screen.getByRole('button', { name: 'Details for Second source' });
  expect(screen.getAllByRole('row')).toHaveLength(3);
  expect(screen.queryByRole('button', { name: 'Test acquisition' })).toBeNull();
  fireEvent.click(first);
  expect(screen.getByRole('region', { name: 'Daily news settings' })).toBeTruthy();
  fireEvent.click(second);
  expect(first.getAttribute('aria-expanded')).toBe('false');
  expect(screen.queryByRole('region', { name: 'Daily news settings' })).toBeNull();
  expect(screen.getByRole('region', { name: 'Second source settings' })).toBeTruthy();
});

it('loads the saved source and submits only editable fields that changed', async () => {
  const endpoint = `${sources}/news%2Ffeed`;
  const fetchMock = mockServer({
    [sourceList]: { total: 2, sources: [source] },
    [session]: { csrf_token: 'oidc-token' },
    [`PUT ${endpoint}`]: { id: source.id, name: 'Daily news', enabled: false, interval_minutes: 120 },
  });
  render(<Sources />);

  fireEvent.click(await screen.findByRole('button', { name: 'Details for Daily news' }));
  const interval = await screen.findByRole('spinbutton', { name: 'Polling interval (minutes)' }) as HTMLInputElement;
  expect(interval.value).toBe('90');
  expect(screen.getByText(source.url)).toBeTruthy();
  expect(screen.getByRole('cell', { name: 'rss' })).toBeTruthy();
  expect(screen.getByText('news')).toBeTruthy();
  expect(fetchMock.mock.calls).toHaveLength(1);
  fireEvent.change(interval, { target: { value: '120' } });
  fireEvent.click(screen.getByRole('checkbox', { name: 'Source enabled' }));
  fireEvent.click(screen.getByRole('button', { name: 'Save settings' }));

  expect(await screen.findByText('Settings saved.')).toBeTruthy();
  expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([sourceList, session, endpoint]);
  expect(fetchMock).toHaveBeenLastCalledWith(endpoint, expect.objectContaining({
    method: 'PUT',
    credentials: 'same-origin',
    headers: expect.objectContaining({ 'X-CSRF-Token': 'oidc-token' }),
    body: JSON.stringify({ enabled: false, interval_minutes: 120 }),
  }));
  fireEvent.click(screen.getByRole('button', { name: 'Save settings' }));
  expect(await screen.findByText('No changes to save.')).toBeTruthy();
  expect(fetchMock.mock.calls).toHaveLength(3);
});

const cveConfig = {
  enabled: true, schedule_minutes: 60, retention_days: 365,
  nvd: { api_base: 'https://nvd.example.org/cves', results_per_page: 100, extra: 'future NVD field' },
  filters: { min_cvss: null, severities: ['HIGH', 'OTHER'], vendor_keywords: [], product_keywords: ['one,two'], future: [1] },
  extra: { key: 'future setting' },
};

it('saves typed CVE settings and retains unknown fields at every level', async () => {
  const fetchMock = mockServer({
    [cve]: { settings: { ...cveConfig, last_run_at: '2026-11-26T10:00:00Z' } },
    [session]: { csrf_token: 'oidc-token' },
    [`PUT ${cve}`]: { status: 'ok' },
  });
  render(<CveSettings />);

  expect(await screen.findByText(/Last successful sync 2026-11-26/)).toBeTruthy();
  expect(screen.getByRole('heading', { name: 'Known Exploited Vulnerabilities (KEV)' })).toBeTruthy();
  fireEvent.change(screen.getByRole('spinbutton', { name: 'Minimum CVSS score' }), { target: { value: '7.5' } });
  fireEvent.change(screen.getByRole('textbox', { name: 'Vendor keywords' }), { target: { value: 'Vendor A\nVendor B' } });
  fireEvent.click(screen.getByRole('checkbox', { name: 'critical' }));
  const kev = screen.getByRole('checkbox', { name: 'Check CVEs against the CISA KEV catalog' }) as HTMLInputElement;
  expect(kev.checked).toBe(true);
  fireEvent.click(kev);
  fireEvent.click(screen.getByRole('button', { name: 'Save settings' }));

  expect(await screen.findByText('Settings saved.')).toBeTruthy();
  const write = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT')?.[1];
  expect(write?.headers).toMatchObject({ 'X-CSRF-Token': 'oidc-token' });
  expect(JSON.parse(String(write?.body))).toEqual({
    settings: {
      ...cveConfig,
      kev_enabled: false,
      filters: { ...cveConfig.filters, min_cvss: 7.5, vendor_keywords: ['Vendor A', 'Vendor B'], severities: ['HIGH', 'OTHER', 'CRITICAL'] },
    },
  });
});

it('keeps edits when the session expires and never submits a write without CSRF', async () => {
  const fetchMock = mockServer({
    [cve]: { settings: cveConfig },
    [session]: Response.json({}, { status: 401 }),
  });
  render(<CveSettings />);

  const retention = await screen.findByRole('spinbutton', { name: 'Retention (days)' }) as HTMLInputElement;
  fireEvent.change(retention, { target: { value: '30' } });
  fireEvent.click(screen.getByRole('button', { name: 'Save settings' }));

  expect(await screen.findByText('Your admin session has expired.')).toBeTruthy();
  expect(screen.getByRole('link', { name: 'Sign in' })).toBeTruthy();
  expect(retention.value).toBe('30');
  expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([cve, session]);
});


it('requests a new source page and page size from the server', async () => {
  const second = { ...source, id: 'second', name: 'Second source' };
  const fetchMock = mockServer({
    [sourceList]: { total: 51, sources: [source] },
    [sources + '?page=2&page_size=25']: { total: 51, sources: [second] },
    [sources + '?page=1&page_size=100']: { total: 51, sources: [source, second] },
  });
  render(<Sources />);
  await screen.findByRole('rowheader', { name: source.name });
  fireEvent.click(screen.getByRole('button', { name: 'Next page' }));
  await screen.findByRole('rowheader', { name: second.name });
  fireEvent.change(screen.getByRole('combobox', { name: 'Rows per page' }), { target: { value: '100' } });
  await screen.findByRole('rowheader', { name: source.name });
  expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
    sourceList, sources + '?page=2&page_size=25', sources + '?page=1&page_size=100',
  ]);
});
