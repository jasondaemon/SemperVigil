// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import InferenceConfig from './InferenceConfig';

const api = '/api/v1/admin-workspace/inference-config';
const route = `${api}/routes/summarize_article`;
const snapshot = {
  prompt: { id: 'prompt-1', version: '2', system_template: 'Summarize.', user_template: '{{ input }}' },
  schema: { type: 'object' },
  profile: { name: 'Luna summary', params: { max_completion_tokens: 1000, temperature: 0.2 } },
  route: { attempts: [{ provider: { id: 'provider-1', type: 'openai_compatible' }, model: { model_name: 'gpt-6-luna' } }] },
};
const current = { revision_id: null, generation: 0 };
const draft = { revision_id: 'draft-1', created_at: '2026-11-26T10:00:00Z', created_by: 'operator', snapshot };
const digest = 'a'.repeat(64);

function mockServer(responses: Record<string, unknown> = {}) {
  const defaults: Record<string, unknown> = {
    [`${route}/current-settings`]: { origin: 'existing', current, profile_name: 'Production summary', model_name: 'existing-model' },
    [`${route}/starter`]: snapshot,
    [`${route}/revisions`]: { current, revisions: [] },
    [`${route}/audit`]: { audit: [] },
    '/auth/oidc/session': { csrf_token: 'session-csrf' },
    ...responses,
  };
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    const key = init?.method === 'POST' ? `POST ${url}` : url;
    if (!Object.hasOwn(defaults, key)) throw new Error(`Unexpected fetch ${key}`);
    const value = defaults[key];
    return value instanceof Response ? value : Response.json(value);
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe('AI Configuration', () => {
  it('saves a new typed draft with session CSRF and preserves unrelated snapshot fields', async () => {
    const fetchMock = mockServer({ [`POST ${route}/revisions`]: draft });
    render(<InferenceConfig />);

    expect(await screen.findByText('Existing routing · Production summary · existing-model')).toBeTruthy();
    const instructions = await screen.findByRole('textbox', { name: 'System instructions' });
    await waitFor(() => expect((instructions as HTMLTextAreaElement).disabled).toBe(false));
    expect(fetchMock.mock.calls.some(([url]) => url === '/auth/oidc/session')).toBe(false);
    fireEvent.change(instructions, { target: { value: 'Summarize source claims only.' } });
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Maximum output tokens' }), { target: { value: '800' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save draft' }));

    expect(await screen.findByText('Draft saved. Future edits will create another revision.')).toBeTruthy();
    expect(fetchMock).toHaveBeenCalledWith('/auth/oidc/session', expect.objectContaining({
      credentials: 'same-origin', cache: 'no-store',
    }));
    const write = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST')?.[1];
    expect(write?.headers).toMatchObject({ 'X-CSRF-Token': 'session-csrf', 'Content-Type': 'application/json' });
    expect(JSON.parse(String(write?.body))).toEqual({
      snapshot: {
        ...snapshot,
        prompt: { system_template: 'Summarize source claims only.', user_template: '{{ input }}' },
        profile: { ...snapshot.profile, params: { max_completion_tokens: 800, temperature: 0.2 } },
      },
    });
  });

  it('pins the stored article input, compares outputs, and sends the observed generation on activation', async () => {
    const fetchMock = mockServer({
      [`${route}/revisions`]: { current, revisions: [draft] },
      [`${api}/articles?query=source`]: { articles: [{ id: 42, title: 'Example article', source_id: 'feed' }] },
      [`${api}/articles/42/input`]: { article_id: 42, title: 'Example article', input_sha256: digest, characters: 200 },
      [`POST ${route}/revisions/draft-1/evaluate`]: {
        revision_id: 'draft-1', article_id: 42, input_sha256: digest, schema_valid: true,
        baseline: { output: 'Original summary', model: 'existing-model' }, raw: '{"summary":"Candidate summary"}',
      },
      [`POST ${route}/activate`]: Response.json({ detail: 'inference_config_current_changed' }, { status: 409 }),
    });
    render(<InferenceConfig />);

    const revision = await screen.findByRole('combobox', { name: 'Configuration to edit and evaluate' });
    await waitFor(() => expect((revision as HTMLSelectElement).disabled).toBe(false));
    fireEvent.change(revision, { target: { value: 'draft-1' } });
    fireEvent.change(screen.getByRole('searchbox', { name: 'Find stored articles' }), { target: { value: 'source' } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));
    fireEvent.change(await screen.findByRole('combobox', { name: 'Evaluation article' }), { target: { value: '42' } });
    expect(await screen.findByText(/200 characters/)).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'Evaluate saved revision' }));

    expect(await screen.findByText('Original summary')).toBeTruthy();
    expect(screen.getByText('Candidate summary')).toBeTruthy();
    expect(screen.getByText(/Candidate revision draft-1/)).toBeTruthy();
    expect(fetchMock).toHaveBeenCalledWith(`${route}/revisions/draft-1/evaluate`, expect.objectContaining({
      method: 'POST', body: JSON.stringify({ article_id: 42, expected_input_sha256: digest }),
    }));

    fireEvent.change(screen.getByRole('textbox', { name: 'Reason for changing the active revision' }), {
      target: { value: 'Reviewed the comparison' },
    });
    const activate = screen.getByRole('button', { name: 'Activate selected revision' }) as HTMLButtonElement;
    fireEvent.click(activate);
    expect(await screen.findByText(/active configuration changed. Reload/)).toBeTruthy();
    expect(activate.disabled).toBe(true);
    expect(fetchMock).toHaveBeenCalledWith(`${route}/activate`, expect.objectContaining({
      method: 'POST',
      body: JSON.stringify({
        revision_id: 'draft-1', expected_revision_id: null, expected_generation: 0, reason: 'Reviewed the comparison',
      }),
    }));
  });

  it('shows extraction limits and can restore a previously active revision with an audited reason', async () => {
    const extraction = `${api}/routes/article_enrich_products`;
    const active = { revision_id: 'active-1', generation: 8 };
    const audit = {
      generation: 7, action: 'activate', from_revision_id: null, to_revision_id: draft.revision_id,
      actor: 'reviewer', reason: 'Qualified with fixtures', created_at: draft.created_at,
    };
    const fetchMock = mockServer({
      [`${extraction}/current-settings`]: { origin: 'revision', current: active, snapshot },
      [`${extraction}/audit`]: { audit: [audit] },
      [`${extraction}/revisions`]: { current: active, revisions: [draft] },
      [`${extraction}/revisions/draft-1/evaluation`]: {
        input_sha256: digest, schema_valid: true, article_id: null, baseline: null,
        raw: '{"items":[]}', qualification_passed: true, expected_items_empty: true,
      },
      [`POST ${extraction}/rollback`]: audit,
    });
    render(<InferenceConfig />);

    await screen.findByText('Existing routing · Production summary · existing-model');
    const stage = screen.getByRole('button', { name: 'Article products' }) as HTMLButtonElement;
    await waitFor(() => expect(stage.disabled).toBe(false));
    fireEvent.click(stage);
    expect(await screen.findByText(/Extraction qualification requires passing fixture evaluations/)).toBeTruthy();
    expect(screen.queryByRole('searchbox')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Evaluate saved revision' })).toBeNull();

    fireEvent.change(screen.getByRole('combobox', { name: 'Configuration to edit and evaluate' }), {
      target: { value: 'draft-1' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Load latest result' }));
    expect(await screen.findByText('Output matched the expected results.')).toBeTruthy();
    fireEvent.change(screen.getByRole('textbox', { name: 'Reason for changing the active revision' }), {
      target: { value: 'Restore qualified extraction' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Roll back to selected revision' }));
    expect(await screen.findByText('Routing updated.')).toBeTruthy();
    expect(fetchMock).toHaveBeenCalledWith(`${extraction}/rollback`, expect.objectContaining({
      method: 'POST',
      body: JSON.stringify({
        revision_id: 'draft-1', expected_revision_id: 'active-1', expected_generation: 8,
        reason: 'Restore qualified extraction',
      }),
    }));
  });

  it('shows the sign-in link for an expired session', async () => {
    mockServer({ [`${route}/current-settings`]: new Response(null, { status: 401 }) });
    render(<InferenceConfig />);

    const alert = await screen.findByRole('alert');
    expect(within(alert).getByRole('link', { name: 'Sign in' }).getAttribute('href')).toBe('/auth/oidc/login');
    expect(screen.queryByRole('button', { name: 'Save draft' })).toBeNull();
  });
});
