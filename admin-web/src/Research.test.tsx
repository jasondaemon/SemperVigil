// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import Research from './Research';

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

it('filters the paper list and reads exact evidence and related reporting through the workspace route', async () => {
  const item = { digest: 'a'.repeat(64), status: 'html_ready', review_status: 'pass', topics: ['ai-security'],
    source_url: 'https://arxiv.org/abs/2612.05999v1',
    paper: { version: '2612.05999v1', title: 'Research example', authors: ['An author'],
      abstract: 'An abstract', published_at: '2026-12-03', categories: ['cs.CR'] } };
  const fetchMock = vi.fn().mockImplementation(async (url: string) => Response.json(url === '/auth/oidc/session'
    ? { csrf_token: 'test-csrf' } : url.endsWith('/decision') ? {} : url.includes(item.digest)
    ? { ...item, can_review: true, passages: [{ id: 'p0001', section: 'Methods', text: 'Verified passage' }],
      drafts: [{ digest: 'b'.repeat(64), article_id: 42, state: 'awaiting_illustration', image_ready: true,
        featured_image: { sha256: 'c'.repeat(64), alt_text: 'Illustrated research finding' },
        report: { title: 'Editorial draft', findings: [], applicability: [], limitations: [] } }],
      related_articles: [{ id: 42, title: 'Related story' }] }
    : { available: true, total: 1, rows: [item], topics: ['ai-security'], categories: ['cs.CR'] }));
  vi.stubGlobal('fetch', fetchMock);
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter initialEntries={['/research/arxiv']}>
    <Routes><Route path="/research/arxiv/:digest?" element={<Research />} /></Routes>
  </MemoryRouter></QueryClientProvider>);
  const paper = await screen.findByRole('link', { name: 'Research example' });
  expect(screen.getByRole('cell', { name: 'Cryptography and Security' })).toBeTruthy();
  expect(screen.getByRole('columnheader', { name: 'Review status' })).toBeTruthy();
  expect(screen.getByRole('cell', { name: 'Approved' })).toBeTruthy();
  expect(paper.closest('tr')?.querySelector('br')).toBeNull();
  expect(screen.getByRole('option', { name: 'Cryptography and Security' }).getAttribute('value')).toBe('cs.CR');
  fireEvent.change(screen.getByLabelText('arXiv category'), { target: { value: 'cs.CR' } });
  await waitFor(() => expect(fetchMock.mock.calls.some(([url]) => url.includes('category=cs.CR'))).toBe(true));
  fireEvent.change(screen.getByLabelText('Evidence status'), { target: { value: 'html_ready' } });
  await waitFor(() => expect(fetchMock.mock.calls.some(([url]) => url.includes('status=html_ready'))).toBe(true));
  fireEvent.click(paper);
  expect(await screen.findByText('Verified passage')).toBeTruthy();
  expect(screen.getByRole('img', { name: 'Illustrated research finding' }).getAttribute('src'))
    .toBe(`https://cybernews.jasondaemon.net/illustrations/42/hero.webp?v=${'c'.repeat(64)}`);
  expect(screen.getByRole('link', { name: 'Related story' }).getAttribute('href')).toBe('/content/articles/42/show');
  fireEvent.change(screen.getByLabelText('Editorial reason'), { target: { value: 'Practical defense for tenant isolation' } });
  fireEvent.click(screen.getByRole('button', { name: 'Approve for Jorge' }));
  await screen.findByText('Editorial decision saved.');
  expect(fetchMock).toHaveBeenCalledWith(expect.stringMatching(/\/decision$/), expect.objectContaining({
    method: 'POST', body: JSON.stringify({ action: 'select', reason: 'Practical defense for tenant isolation' }),
  }));
});

it('loads live selection thresholds and rules when the criteria disclosure opens', async () => {
  const fetchMock = vi.fn().mockImplementation(async (url: string) => Response.json(url.endsWith('/configuration')
    ? { available: true, selected_at: 8, held_at: 4, rules_version: 'research-v2', groups: [],
      rules: [{ label: 'Practical security', points: 4, phrases: ['prompt injection'] }] }
    : { available: true, total: 0, rows: [], topics: [], categories: [] }));
  vi.stubGlobal('fetch', fetchMock);
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><Research /></MemoryRouter></QueryClientProvider>);
  const section = screen.getByText('Selection criteria').closest('details')!;
  section.open = true;
  fireEvent(section, new Event('toggle'));
  expect(await screen.findByText('Selected at 8 points or higher.')).toBeTruthy();
  expect(screen.getByText('Practical security (+4)')).toBeTruthy();
  expect(screen.getByText('prompt injection')).toBeTruthy();
});

it('shows recorded intake metrics and requests paginated lifecycle views', async () => {
  const fetchMock = vi.fn().mockImplementation(async (url: string) => Response.json(url.includes('/activity')
    ? { available: true, days: [{ day: '2026-12-05', checked: 42, collected: 30,
      success: 3, failure: 1, discovery_failures: 0 }] }
    : { available: true, total: 60, rows: [], topics: [], categories: [] }));
  vi.stubGlobal('fetch', fetchMock);
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><Research /></MemoryRouter></QueryClientProvider>);
  expect(await screen.findByText('Today · 2026-12-05 UTC')).toBeTruthy();
  expect(screen.getByText('42', { selector: 'dd' })).toBeTruthy();
  fireEvent.change(screen.getByLabelText('Paper list'), { target: { value: 'retained' } });
  fireEvent.change(screen.getByLabelText('Papers per page'), { target: { value: '50' } });
  await waitFor(() => expect(fetchMock.mock.calls.some(([url]) =>
    url.includes('view=retained') && url.includes('page_size=50'))).toBe(true));
  const next = screen.getByRole<HTMLButtonElement>('button', { name: 'Next' });
  await waitFor(() => expect(next.disabled).toBe(false));
  fireEvent.click(next);
  await waitFor(() => expect(fetchMock.mock.calls.some(([url]) =>
    url.includes('view=retained') && url.includes('page=2'))).toBe(true));
});
