// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import { App } from './App';

const api = '/api/v1/admin-workspace/breaches';
const scriptText = '<script>window.testBreachScript = true</script>';

function openWorkspace(path: string, enabled = true) {
  if (enabled) {
    const meta = document.createElement('meta');
    meta.name = 'sv-admin-breaches';
    meta.content = 'enabled';
    document.head.append(meta);
  }
  return render(<MemoryRouter basename="/admin/workspace" initialEntries={[`/admin/workspace${path}`]}>
    <App />
  </MemoryRouter>);
}

afterEach(() => {
  cleanup();
  document.querySelector('meta[name="sv-admin-breaches"]')?.remove();
  vi.unstubAllGlobals();
});

it('filters notices and paginates source coverage independently', async () => {
  const fetcher = vi.fn().mockImplementation(async (url: string) => {
    if (url === api + '/sources?limit=25&offset=0') {
      return Response.json({ total: 27, items: [{
        id: 'ca', name: 'California DOJ', jurisdiction: 'California', enabled: true, availability: 'Verified',
        ocr_needed_count: 0, last_check: { status: 'succeeded' },
      }] });
    }
    if (url === api + '/sources?limit=25&offset=25') {
      return Response.json({ total: 27, items: [{ id: 'vt', name: 'Vermont AG', enabled: false }] });
    }
    if (url.startsWith(api + '/notices?')) {
      return Response.json({ total: 1, items: [{ id: 17, organization: 'Example Co', title: 'Example breach report', source_id: 'ca',
        breach_dates: [{ from_date: '2026-10-08', through_date: '2026-10-08' }] }] });
    }
    return new Response(null, { status: 404 });
  });
  vi.stubGlobal('fetch', fetcher);
  openWorkspace('/breaches');
  expect(await screen.findByText('California DOJ')).toBeTruthy();
  const sources = within(screen.getByRole('table', { name: 'Breach sources' }));
  expect(sources.getByRole('cell', { name: '0' })).toBeTruthy();
  expect(sources.getByRole('cell', { name: 'Verified' })).toBeTruthy();
  fireEvent.click(sources.getByRole('button', { name: 'Filter notices by ca' }));
  fireEvent.change(screen.getByLabelText('Name or title'), { target: { value: 'Example' } });
  fireEvent.change(screen.getByLabelText('Breach from'), { target: { value: '2026-10-01' } });
  fireEvent.change(screen.getByLabelText('Extraction status'), { target: { value: 'ocr_needed' } });
  fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }));
  expect(await screen.findByRole('link', { name: 'Example breach report' })).toBeTruthy();
  const reports = screen.getByRole('table', { name: 'Breach reports' });
  expect(within(reports).getAllByRole('row')).toHaveLength(2);
  expect(within(reports).getByText('2026-10-08')).toBeTruthy();
  expect(reports.compareDocumentPosition(screen.getByText('California DOJ'))
    & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(fetcher).toHaveBeenCalledWith(
    api + '/notices?limit=25&offset=0&source=ca&q=Example&breach_from=2026-10-01&extraction_status=ocr_needed', expect.anything(),
  );
  fireEvent.click(screen.getAllByRole('button', { name: 'Next' })[1]);
  expect(await screen.findByText('Vermont AG')).toBeTruthy();
  expect(screen.getByRole('cell', { name: 'Disabled' })).toBeTruthy();
});

it('renders extracted markup as text and opens official PDFs without a referrer', async () => {
  const fetcher = vi.fn().mockImplementation(async (url: string) => {
    if (url === api + '/notices/17') return Response.json({
      id: 17, organization: 'Example Co', title: 'Example breach report', observation_total: 1, document_total: 1,
      observations: [{ id: 1, response_sha256: 'response_hash' }],
      documents: [{ id: 22, role: 'sample_notice', extraction_status: 'text_ready', content_sha256: 'document_hash', text_preview: 'Retained original text' }],
    });
    if (url.startsWith(api + '/documents/22?')) return Response.json({
      url: 'https://oag.ca.gov/example.pdf', media_type: 'application/pdf', content_sha256: 'document_hash',
      text_preview: scriptText, page_count: 1, pages_total: 1, pages: [{ page: 1, text: 'Page text' }],
    });
    return new Response(null, { status: 404 });
  });
  vi.stubGlobal('fetch', fetcher);
  const { container } = openWorkspace('/breaches/notices/17?source=ca');
  expect((await screen.findByRole('link', { name: 'Back to Breaches' })).getAttribute('href')).toBe('/admin/workspace/breaches?source=ca');
  expect(await screen.findByRole('heading', { name: 'Example breach report' })).toBeTruthy();
  expect(screen.getByText('Retained original text')).toBeTruthy();
  fireEvent.click(screen.getByRole('link', { name: 'Read extracted pages and download PDF' }));
  expect(await screen.findByText(scriptText)).toBeTruthy();
  expect(container.querySelector('script, iframe, object, embed')).toBeNull();
  const reference = screen.getByRole('link', { name: /Official PDF reference/ });
  expect(reference.getAttribute('href')).toBe('https://oag.ca.gov/example.pdf');
  expect(reference.getAttribute('rel')).toBe('noopener noreferrer');
  expect(screen.getByRole('link', { name: 'Download retained PDF' }).getAttribute('href')).toBe(api + '/documents/22/pdf');
  expect(screen.getByText('Page 1')).toBeTruthy();
});

it('leaves the navigation and route unavailable without the server feature marker', () => {
  vi.stubGlobal('fetch', vi.fn());
  openWorkspace('/breaches', false);
  expect(screen.queryByRole('link', { name: 'Breaches' })).toBeNull();
  expect(screen.getByRole('heading', { name: 'Page not found' })).toBeTruthy();
  expect(fetch).not.toHaveBeenCalled();
});


it('shows the Events rationale and submits a request pinned to the current filing revision', async () => {
  const fetcher = vi.fn().mockImplementation(async (url: string) => {
    if (url === '/auth/oidc/session') return Response.json({ csrf_token: 'test-csrf' });
    if (url === api + '/notices/17/event-request') return Response.json({ status: 'queued', sequence: 4 });
    if (url === api + '/notices/17') return Response.json({
      id: 17, title: 'Example breach report',
      event_review: { observation_id: 23, can_advance: true, items: [
        { sequence: 3, current: true, decision: 'hold', rationale: 'Scope could not be corroborated.' },
      ] },
    });
    return new Response(null, { status: 404 });
  });
  vi.stubGlobal('fetch', fetcher);
  openWorkspace('/breaches/notices/17');
  expect(await screen.findByText('Scope could not be corroborated.')).toBeTruthy();
  fireEvent.change(screen.getByLabelText('Reason to advance'), { target: { value: 'Review affected customers' } });
  fireEvent.click(screen.getByRole('button', { name: 'Request Event report' }));
  expect(await screen.findByText('Event report requested. Jorge will see it in the Events queue.')).toBeTruthy();
  expect(fetcher).toHaveBeenCalledWith(api + '/notices/17/event-request', expect.objectContaining({
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': 'test-csrf' },
    body: JSON.stringify({ observation_id: 23, reason: 'Review affected customers' }),
  }));
});
