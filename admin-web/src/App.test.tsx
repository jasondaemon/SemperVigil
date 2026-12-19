// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from './App';

const base = '/admin/workspace';
const endpoint = '/api/v1/admin-workspace/overview?period=today';
const jobsEndpoint = '/api/v1/admin-workspace/jobs';
const provenanceEndpoint = '/api/v1/admin-workspace/inference-config/jobs/job-123';
const provenanceRoute = '/jobs/job-123/show';

function openWorkspace(path = '/') {
  return render(
    <MemoryRouter basename={base} initialEntries={[`${base}${path}`]}>
      <App />
    </MemoryRouter>,
  );
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe('workspace', () => {
  it('requests grouped stage usage and keeps exact calls in a disclosure', async () => {
    const stage = 'article_metadata_publish:40449:1:request';
    const fetchUsage = vi.fn().mockResolvedValue(Response.json({
      totals: { calls: 2, charged_usd: '0.00025', outstanding_usd: '0.0001' },
      stages: [{ stage: 'article_metadata_publish', calls: 2, charged_usd: '0.00025', outstanding_usd: '0.0001' }],
      calls: [{ id: 'call-id', stage, provider: 'OpenAI', model: 'model', status: 'charged',
        at: '2026-12-02T20:00:00Z', charged_usd: '0.00025', outstanding_usd: '0', usage: null }],
      traces: [],
    }));
    vi.stubGlobal('fetch', fetchUsage);
    openWorkspace('/dashboard/usage');

    expect(await screen.findByRole('rowheader', { name: 'Article metadata extraction' })).toBeTruthy();
    expect(fetchUsage).toHaveBeenCalledWith('/api/v1/admin-workspace/usage?hours=24&group_stages=true', expect.anything());
    const summary = screen.getByText('Latest budget calls (1)');
    const details = summary.closest('details');
    expect(details?.open).toBe(false);
    fireEvent.click(summary);
    expect(details?.open).toBe(true);
    expect(screen.getByRole('cell', { name: stage })).toBeTruthy();
    expect(screen.getByRole('cell', { name: 'call-id' })).toBeTruthy();
  });

  it('loads the session-backed dashboard and exposes its content through named landmarks', async () => {
    const inputHash = '0123456789abcdef'.repeat(4);
    const fetchOverview = vi.fn().mockImplementation(async (url: string) =>
      url === endpoint ? Response.json({
        jobs: [{ status: 'queued', count: 17 }, { status: 'failed', count: 0 }],
        publishing: { latest_job_status: 'succeeded' },
      }) : url === jobsEndpoint ? Response.json({
        jobs: [{
          id: 'job-123', job_type: 'summarize_article_llm', status: 'failed',
          requested_at: '2026-11-27', queue: 'llm_local', attempts: 2,
          failure_category: 'content_guard', has_provenance: true,
        }, {
          id: 'job-124', job_type: 'build_site', status: 'queued', requested_at: '2026-11-26',
          queue: 'build', attempts: 0, failure_category: null, has_provenance: false,
        }],
      }) : url === provenanceEndpoint ? Response.json({
        id: 'job-123', status: 'failed',
        revisions: [
          { route: 'summarize_article', revision_id: 'revision-456', input_sha256: inputHash, error: 'private pin error' },
          { route: 'article_context_pack', revision_id: null, input_sha256: inputHash },
        ],
        payload: 'private job payload', error: 'private job error',
      }) : Response.json({ actionable: 3, historical: 7, all: 10 }),
    );
    vi.stubGlobal('fetch', fetchOverview);
    openWorkspace();

    const main = screen.getByRole('main');
    expect(screen.getByRole('link', { name: 'Skip to main content' }).getAttribute('href')).toBe(`#${main.id}`);
    expect(within(main).getByRole('heading', { level: 1, name: 'Dashboard' })).toBeTruthy();
    expect(within(main).getByRole('status').textContent).toMatch(/loading dashboard/i);

    const jobs = await within(main).findByRole('region', { name: 'Jobs by status' });
    expect(within(main).getByRole('button', { name: 'Today', pressed: true })).toBeTruthy();
    expect(within(jobs).getByText('queued')).toBeTruthy();
    expect(within(jobs).getByText('17')).toBeTruthy();
    expect(within(jobs).getByText('0')).toBeTruthy();
    const publishing = within(main).getByRole('region', { name: 'Latest publishing job' });
    expect(within(publishing).getByText('succeeded')).toBeTruthy();
    expect(fetchOverview).toHaveBeenCalledWith(endpoint, expect.objectContaining({
      credentials: 'same-origin',
      cache: 'no-store',
      redirect: 'error',
      headers: { Accept: 'application/json' },
      signal: expect.any(AbortSignal),
    }));
    const link = await screen.findByRole('link', { name: 'Missing summaries (3)' });
    expect(link.getAttribute('href')).toBe(`${base}/content/articles?summary_scope=actionable`);
    fireEvent.click(within(main).getByRole('link', { name: 'Recent jobs' }));
    const recentJobs = within(main).getByRole('region', { name: 'Job history' });
    const provenance = await within(recentJobs).findByRole('link', { name: 'View provenance for job-123' });
    expect(provenance.getAttribute('href')).toBe(`${base}${provenanceRoute}`);
    const failedJob = within(recentJobs).getByRole('row', { name: /summarize_article_llm/ });
    expect(within(failedJob).getByText('failed')).toBeTruthy();
    expect(within(failedJob).getByText('content guard')).toBeTruthy();
    const queuedJob = within(recentJobs).getByRole('row', { name: /build_site/ });
    expect(within(queuedJob).getByText('queued')).toBeTruthy();
    expect(within(queuedJob).queryByRole('link')).toBeNull();
    expect(fetchOverview).toHaveBeenCalledWith(jobsEndpoint, expect.objectContaining({
      credentials: 'same-origin', cache: 'no-store', signal: expect.any(AbortSignal),
    }));
    expect(fetchOverview).toHaveBeenCalledWith(
      '/api/v1/admin-workspace/content/articles/summary-coverage', expect.anything(),
    );

    expect(fetchOverview.mock.calls.some(([url]) => url === provenanceEndpoint)).toBe(false);
    expect(provenance.tabIndex).toBe(0);
    provenance.focus();
    expect(document.activeElement).toBe(provenance);
    // Native link activation dispatches a click for keyboard use in the browser.
    fireEvent.click(provenance, { detail: 0 });
    const heading = within(main).getByRole('heading', { level: 1, name: 'Job provenance' });
    expect(document.activeElement).toBe(heading);
    const pins = await within(main).findByRole('table', { name: 'Recorded inference provenance' });
    expect(within(main).getByText('Status: failed')).toBeTruthy();
    const summary = within(pins).getByRole('row', { name: /summarize_article/ });
    expect(within(summary).getByText('revision-456')).toBeTruthy();
    expect(within(summary).getByText(inputHash)).toBeTruthy();
    const context = within(pins).getByRole('row', { name: /article_context_pack/ });
    expect(within(context).getByText('Unavailable')).toBeTruthy();
    expect(main.textContent).not.toMatch(/private (job|pin)/);
    expect(fetchOverview).toHaveBeenCalledWith(provenanceEndpoint, expect.objectContaining({
      credentials: 'same-origin', cache: 'no-store', redirect: 'error', signal: expect.any(AbortSignal),
    }));
    const back = within(main).getByRole('link', { name: 'Back to Dashboard' });
    back.focus();
    expect(document.activeElement).toBe(back);
    fireEvent.click(back, { detail: 0 });
    expect(document.activeElement).toBe(within(main).getByRole('heading', { level: 1, name: 'Dashboard' }));
  });

  it('loads provenance from a direct workspace URL and retries a failed request without exposing its error', async () => {
    let finishRequest!: (response: Response) => void;
    const requests = vi.fn()
      .mockImplementationOnce(() => new Promise<Response>(resolve => { finishRequest = resolve; }))
      .mockResolvedValueOnce(Response.json({ id: 'job-123', revisions: [] }));
    vi.stubGlobal('fetch', requests);
    openWorkspace(provenanceRoute);

    expect(screen.getByRole('status').textContent).toBe('Loading job provenance…');
    await waitFor(() => expect(requests).toHaveBeenCalledTimes(1));
    finishRequest(Response.json({ detail: 'private database error' }, { status: 500 }));
    expect((await screen.findByRole('alert')).textContent).toContain('Job provenance could not be loaded.');
    expect(screen.queryByText('private database error')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText('No provenance was recorded for this job.')).toBeTruthy();
    expect(screen.getByText('Status: Unavailable')).toBeTruthy();
    expect(screen.queryByRole('table')).toBeNull();
    expect(requests).toHaveBeenCalledTimes(2);
  });

  it.each([
    [401, 'Sign in to view job provenance.'],
    [403, 'Your account does not have access to job provenance.'],
    [404, 'This job could not be found.'],
  ])('handles HTTP %s for the protected provenance endpoint', async (status, message) => {
    const requests = vi.fn().mockResolvedValue(Response.json({ detail: 'private reason' }, { status }));
    vi.stubGlobal('fetch', requests);
    openWorkspace(provenanceRoute);

    expect((await screen.findByRole('alert')).textContent).toContain(message);
    const signIn = screen.queryByRole('link', { name: 'Sign in' });
    expect(signIn?.getAttribute('href')).toBe(status === 401 ? '/auth/oidc/login' : undefined);
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull();
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.queryByText('private reason')).toBeNull();
    expect(requests).toHaveBeenCalledTimes(1);
  });

  it('rejects malformed provenance without rendering unexpected field values', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json({
      id: 'job-123', status: 'failed',
      revisions: [{ route: 'summarize_article', input_sha256: { value: 'private input' } }],
    })));
    openWorkspace(provenanceRoute);

    expect((await screen.findByRole('alert')).textContent).toContain('Job provenance could not be loaded.');
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.queryByText('private input')).toBeNull();
  });

  it('revokes the session with CSRF and waits for explicit sign-in', async () => {
    const sessionPath = '/auth/oidc/session';
    const requests = vi.fn(async (url: string, options?: RequestInit) => {
      if (url === sessionPath) {
        return options?.method === 'DELETE'
          ? new Response(null, { status: 204 })
          : Response.json({ csrf_token: 'logout-test-token' });
      }
      if (url === endpoint) {
        return Response.json({ jobs: [], publishing: { latest_job_status: null } });
      }
      if (url === jobsEndpoint) return Response.json({ jobs: [] });
      return contentPage([], 0);
    });
    vi.stubGlobal('fetch', requests);
    openWorkspace();

    await screen.findByText('No job counts available.');
    fireEvent.click(screen.getByRole('button', { name: 'Sign out' }));
    const heading = await screen.findByRole('heading', { name: 'Signed out' });
    await waitFor(() => expect(document.activeElement).toBe(heading));
    expect(requests).toHaveBeenCalledWith(sessionPath, expect.objectContaining({
      method: 'DELETE',
      credentials: 'same-origin',
      headers: { 'X-CSRF-Token': 'logout-test-token' },
    }));
    expect(screen.queryByRole('navigation', { name: 'Workspace' })).toBeNull();
    expect(screen.getByRole('link', { name: 'Sign in' }).getAttribute('href')).toBe('/auth/oidc/login');
    expect(requests.mock.calls.some(([url]) => url === '/auth/oidc/login')).toBe(false);
  });

  it('shows empty states when there is no job information', async () => {
    vi.stubGlobal('fetch', vi.fn(async (url: string) => {
      if (url === endpoint) return Response.json({ jobs: [], publishing: { latest_job_status: null } });
      if (url === jobsEndpoint) return Response.json({ jobs: [] });
      return contentPage([]);
    }));
    openWorkspace();

    expect(await screen.findByText('No job counts available.')).toBeTruthy();
    expect(screen.getByText('No publishing job status available.')).toBeTruthy();
    fireEvent.click(within(screen.getByRole('main')).getByRole('link', { name: 'Recent jobs' }));
    expect(await screen.findByText('No recent jobs.')).toBeTruthy();
  });

  it('exposes the backend sign-in link on an expired session', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: 401 })));
    openWorkspace();

    const alert = await screen.findByRole('alert');
    expect(within(alert).getByRole('link', { name: 'Sign in' }).getAttribute('href')).toBe('/auth/oidc/login');
    expect(screen.queryByRole('region', { name: 'Jobs by status' })).toBeNull();
  });

  it('shows an access error for a forbidden session', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: 403 })));
    openWorkspace();

    expect((await screen.findByRole('alert')).textContent).toMatch(/does not have access/);
    expect(screen.queryByRole('link', { name: 'Sign in' })).toBeNull();
  });

  it('lets the operator retry after an invalid response', async () => {
    const fetchOverview = vi.fn()
      .mockResolvedValueOnce(Response.json({ jobs: [{ status: 'queued', count: '17' }] }))
      .mockResolvedValueOnce(Response.json({ jobs: [], publishing: { latest_job_status: null } }))
      .mockImplementation(async (url: string) => url === jobsEndpoint ? Response.json({ jobs: [] }) : contentPage([]));
    vi.stubGlobal('fetch', fetchOverview);
    openWorkspace();

    const alert = await screen.findByRole('alert');
    fireEvent.click(within(alert).getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText('No job counts available.')).toBeTruthy();
    expect(fetchOverview.mock.calls.filter(([url]) => url === endpoint)).toHaveLength(2);
  });

  it('opens the image from a compact row and restores focus after Escape', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json({
      config: { provider: 'OpenAI', model: 'model', quality: 'standard', size: '1024x1024', paused: false,
        monthly_budget_usd: null, target_coverage: 7 },
      jobs: [],
      assets: [{ id: 'asset', article_id: 1, job_id: 'job', subject: 'Defensive illustration',
        generated_at: '2026-12-03T18:51:24Z', width: 1024, height: 768, bytes: 2000,
        sha256: 'file-sha', alt_text: 'Shield in a rack', reuse_restrictions: [],
        published_assignments: [{ article_id: 1, published_at: '2026-12-03T18:52:00Z', brief_day: '2026-12-03' }] }],
    })));
    openWorkspace('/system/ai/images');
    const button = await screen.findByRole('button', { name: 'View image: Defensive illustration' });
    expect(screen.getByRole('region', { name: 'Image assets table scroll area' }).classList.contains('compact-table')).toBe(true);
    expect(screen.getByText('20261203 1351.24')).toBeTruthy();
    button.focus();
    fireEvent.click(button);
    const dialog = await screen.findByRole('dialog', { name: 'Defensive illustration' });
    const close = within(dialog).getByRole('button', { name: 'Close' });
    expect(document.activeElement).toBe(close);
    expect(within(dialog).getByRole('img', { name: 'Shield in a rack' }).getAttribute('src'))
      .toBe('https://cybernews.jasondaemon.net/illustrations/1/hero.webp?v=file-sha');
    fireEvent.keyDown(close, { key: 'Escape' });
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    await waitFor(() => expect(document.activeElement).toBe(button));
  });

  it('loads task routes directly and moves focus to the heading on navigation', async () => {
    const fetchContent = vi.fn().mockImplementation(async (url: string) =>
      url === '/api/v1/admin-workspace/publishing' ? Response.json({ builds: [] }) : contentPage([]),
    );
    vi.stubGlobal('fetch', fetchContent);
    openWorkspace('/content/cves');

    const nav = screen.getByRole('navigation', { name: 'Workspace' });
    expect(within(nav).getByRole('link', { name: 'CVEs' }).getAttribute('aria-current')).toBe('page');
    expect(screen.getByRole('heading', { name: 'CVEs', level: 1 })).toBeTruthy();

    for (const name of ['Articles', 'Events', 'Content', 'System', 'Publishing']) {
      const link = within(nav).getByRole('link', { name });
      fireEvent.click(link);
      const heading = screen.getByRole('heading', { name, level: 1 });
      await waitFor(() => expect(document.activeElement).toBe(heading));
      expect(link.getAttribute('aria-current')).toBe('page');
    }
    expect(await screen.findByText('No Hugo builds have been recorded.')).toBeTruthy();
    expect(fetchContent.mock.calls.filter(([url]) => url.startsWith('/api/v1/admin-workspace/content/')).length).toBeGreaterThan(0);
  });
});

const contentEndpoint = '/api/v1/admin-workspace/content';
const status = (state: string, error_kind: string | null = null) => ({
  state, error_kind, has_result: false, model: null, recorded_at: null,
});

function contentPage(items: object[], total = items.length, page = 1) {
  return Response.json({ items, total, page, page_size: 25, counts: {} });
}

describe('read-only content', () => {
  it('paginates filtered articles and preserves the list location from detail', async () => {
    const article = {
      id: 17, title: 'Weekly briefing', source_id: 'bulletins',
      components: {
        summary: status('missing'), fetch: status('error', 'http_429'),
        products: status('checked_none'), actors: status('missing'),
      },
    };
    const fetchContent = vi.fn()
      .mockResolvedValueOnce(contentPage([article], 51))
      .mockResolvedValueOnce(contentPage([{ ...article, id: 18, title: 'Second briefing' }], 51, 2))
      .mockResolvedValueOnce(Response.json({ ...article, id: 18, title: 'Second briefing',
        summary: 'Stored prose', summary_bullets: ['<b>Stored finding</b>'] }))
      .mockImplementation(async () => contentPage([]));
    vi.stubGlobal('fetch', fetchContent);
    openWorkspace('/content/articles?query=briefing&source_id=bulletins&component=products&state=checked_none');

    expect(screen.getByRole('status').textContent).toBe('Loading Articles…');
    expect(await screen.findByText('Checked, none found')).toBeTruthy();
    expect(screen.getAllByText('Missing')).toHaveLength(2);
    expect(screen.getByText(/http 429/)).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'Next page' }));
    fireEvent.click(await screen.findByRole('link', { name: 'Second briefing' }));

    expect(await screen.findByRole('heading', { name: 'Second briefing' })).toBeTruthy();
    expect(screen.getByText('Stored prose')).toBeTruthy();
    expect(screen.getByText('<b>Stored finding</b>')).toBeTruthy();
    expect(screen.getByRole('link', { name: 'Back to Articles' }).getAttribute('href'))
      .toContain('source_id=bulletins&component=products&state=checked_none&page=2');
    expect(fetchContent.mock.calls.slice(0, 3).map(([url]) => url)).toEqual([
      contentEndpoint + '/articles?query=briefing&source_id=bulletins&component=products&state=checked_none&page=1&page_size=25',
      contentEndpoint + '/articles?query=briefing&source_id=bulletins&component=products&state=checked_none&page=2&page_size=25',
      contentEndpoint + '/articles/18',
    ]);
  });

  it('resets article pagination when the page size changes and keeps combined filters', async () => {
    const fetchContent = vi.fn().mockImplementation(async () => contentPage([{
      id: 17, title: 'Weekly briefing', source_id: 'bulletins', components: {},
    }], 101));
    vi.stubGlobal('fetch', fetchContent);
    openWorkspace('/content/articles?query=briefing&source_id=bulletins&page=2');
    const region = await screen.findByRole('region', { name: 'Articles table scroll area' });
    expect(region.tabIndex).toBe(0);
    fireEvent.change(screen.getByRole('combobox', { name: 'Rows per page' }), { target: { value: '100' } });
    expect(await screen.findByText('Page 1 of 2 · 101 records')).toBeTruthy();
    expect(fetchContent.mock.calls.map(([url]) => url)).toEqual([
      contentEndpoint + '/articles?query=briefing&source_id=bulletins&page=2&page_size=25',
      contentEndpoint + '/articles?query=briefing&source_id=bulletins&page=1&page_size=100',
    ]);
  });

  it('keeps result status visible alongside article activity and applicability', async () => {
    const article = {
      id: 25, title: 'Stored briefing', summary: 'Stored result', components: {
        summary: {
          ...status('available'), has_result: true, model: 'stored-model',
          activity: { state: 'running', recorded_at: '2026-11-26T01:00:00Z', error_kind: null },
        },
        fetch: { ...status('error', 'stale_older_than_week'), freshness: 'fetch_marked_stale' },
        products: { ...status('missing'), applicability: 'requires_fetched_text' },
        actors: {
          ...status('missing'),
          activity: { state: 'failed', recorded_at: null, error_kind: 'llm_enrichment_invalid_json' },
        },
      },
    };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(contentPage([article]))
      .mockResolvedValueOnce(Response.json(article)));
    openWorkspace('/content/articles');

    expect(await screen.findByText('Running')).toBeTruthy();
    expect(screen.getByText('Available')).toBeTruthy();
    expect(screen.getByText('Fetch marked stale')).toBeTruthy();
    expect(screen.getByText('Inapplicable until text is fetched')).toBeTruthy();
    expect(screen.getByText(/Latest job failed.*llm enrichment invalid json/)).toBeTruthy();

    fireEvent.click(screen.getByRole('link', { name: 'Stored briefing' }));
    expect(await screen.findByText(/Running.*2026-11-26T01:00:00Z/)).toBeTruthy();
    expect(screen.getByText(/Result stored.*stored-model/)).toBeTruthy();
  });

  it('sends CVE search and severity to the server and maps CVE IDs to detail links', async () => {
    const fetchContent = vi.fn()
      .mockResolvedValueOnce(contentPage([], 0, 3))
      .mockResolvedValueOnce(contentPage([{ cve_id: 'CVE-2026-1234', components: {} }]))
      .mockResolvedValueOnce(Response.json({ cve_id: 'CVE-2026-1234', components: {}, description: 'Raw description' }));
    vi.stubGlobal('fetch', fetchContent);
    openWorkspace('/content/cves?page=3');

    expect(await screen.findByText('No CVEs found on this page.')).toBeTruthy();
    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'CVE-2026' } });
    fireEvent.change(screen.getByRole('textbox', { name: 'Severity' }), { target: { value: 'high' } });
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }));
    fireEvent.click(await screen.findByRole('link', { name: 'CVE-2026-1234' }));

    expect(await screen.findByRole('heading', { name: 'CVE-2026-1234' })).toBeTruthy();
    expect(screen.getByText('Raw description')).toBeTruthy();
    expect(fetchContent.mock.calls.slice(1).map(([url]) => url)).toEqual([
      contentEndpoint + '/cves?query=CVE-2026&severity=high&page=1&page_size=25',
      contentEndpoint + '/cves/CVE-2026-1234',
    ]);
  });

  it('loads event detail and curation separately and links a curation source', async () => {
    const fetchContent = vi.fn()
      .mockResolvedValueOnce(Response.json({ id: 'evt:21', title: 'Event 21', components: {} }))
      .mockResolvedValueOnce(Response.json({
        event_id: 'evt:21', managed: true, next_step: 'review evidence',
        sources: [{ article_id: 12, title: 'Source article', evidence_status: 'accepted' }],
      }));
    vi.stubGlobal('fetch', fetchContent);
    openWorkspace('/content/events/evt%3A21/show');

    const curation = await screen.findByRole('region', { name: 'Curation' });
    expect(await within(curation).findByText('review evidence')).toBeTruthy();
    expect(within(curation).getByText('accepted')).toBeTruthy();
    expect(within(curation).getByRole('link', { name: 'Source article' }).getAttribute('href'))
      .toBe(base + '/content/articles/12/show');
    expect(fetchContent.mock.calls.map(([url]) => url)).toEqual([
      contentEndpoint + '/events/evt%3A21', contentEndpoint + '/events/evt%3A21/curation',
    ]);
  });

  it.each([401, 403])('handles HTTP %s without displaying records', async code => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: code })));
    openWorkspace('/content/events');
    const alert = await screen.findByRole('alert');
    if (code === 401) expect(within(alert).getByRole('link', { name: 'Sign in' }).getAttribute('href')).toBe('/auth/oidc/login');
    else expect(alert.textContent).toMatch(/does not have access/);
    expect(screen.queryByRole('table')).toBeNull();
  });

  it('recovers from a list error through Retry', async () => {
    vi.stubGlobal('fetch', vi.fn()
      .mockResolvedValueOnce(new Response(null, { status: 503 }))
      .mockResolvedValueOnce(contentPage([])));
    openWorkspace('/content/events');
    const alert = await screen.findByRole('alert');
    fireEvent.click(within(alert).getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText('No events found on this page.')).toBeTruthy();
  });

  it('shows saved metadata and the detail-only publication reason', async () => {
    const response = {
      id: 7, title: 'Episode 7: Quarterly news', source_id: 'source',
      original_url: 'https://example.test/podcasts/episode-7',
      tags: ['stored-topic'], verified_public_tags: ['verified-topic'],
      verified_classification: { organizations: ['Example Corp · victim'] },
      suppressed: false, has_fetched_text: true, publication_reason: 'empty_podcast',
      summary: 'Stored description', summary_bullets: ['Fact'], components: {},
    };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json(response)));
    openWorkspace('/content/articles/7/show');
    expect(await screen.findByText('Podcast entry without substantive text')).toBeTruthy();
    expect(screen.getByText('stored-topic')).toBeTruthy();
    expect(screen.getByText('verified-topic')).toBeTruthy();
    expect(screen.getByText('Example Corp · victim')).toBeTruthy();
    expect(screen.getByRole('link', { name: 'Open original article' }).getAttribute('href')).toBe(response.original_url);
  });

  it('handles a missing detail record', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: 404 })));
    openWorkspace('/content/articles/123/show');
    expect((await screen.findByRole('alert')).textContent).toBe('Record not found.');
    expect(screen.getByRole('link', { name: 'Back to Articles' })).toBeTruthy();
  });
});
