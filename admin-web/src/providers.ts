import type { AuthProvider, DataProvider, GetListParams, GetOneParams, Identifier, RaRecord } from 'ra-core';
import { contentFilters, contentResources, type ListResource } from './contentModel';

export const loginPath = '/auth/oidc/login';

export type OverviewPeriod = 'all' | 'week' | 'today' | 'hour';

type Overview = {
  jobs: { status: string; count: number }[];
  publishing: { latest_job_status: string | null; latest_job_at?: string | null };
  queues?: { name: string; backlog: number; running: number; last_success: string | null;
    backlog_by_type?: { job_type: string; count: number }[] }[];
  queue_history?: { bucket: string; counts: Record<string, number> }[];
  active?: { id: string; queue: string | null; job_type: string; worker: string | null; started_at: string | null }[];
};

class HttpError extends Error {
  constructor(readonly status: number) {
    super(`Workspace request failed with HTTP ${status}`);
  }
}

export function isUnauthorized(error: unknown): boolean {
  return error instanceof HttpError && error.status === 401;
}

export function isForbidden(error: unknown): boolean {
  return error instanceof HttpError && error.status === 403;
}

export function isNotFound(error: unknown): boolean {
  return error instanceof HttpError && error.status === 404;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isOverview(value: unknown): value is Overview {
  if (!isRecord(value) || !Array.isArray(value.jobs) || !isRecord(value.publishing)) {
    return false;
  }

  const status = value.publishing.latest_job_status;
  return (status === null || typeof status === 'string') && value.jobs.every(
    job => isRecord(job) && typeof job.status === 'string' &&
      typeof job.count === 'number' && Number.isSafeInteger(job.count) && job.count >= 0,
  );
}

export async function readJson(path: string, signal?: AbortSignal): Promise<unknown> {
  const response = await fetch(path, {
    credentials: 'same-origin',
    headers: { Accept: 'application/json' },
    cache: 'no-store',
    redirect: 'error',
    signal,
  });
  if (!response.ok) throw new HttpError(response.status);

  return response.json();
}

async function getOverview(signal?: AbortSignal, period: OverviewPeriod = 'all'): Promise<Overview> {
  const overview = await readJson('/api/v1/admin-workspace/overview' + (period === 'all' ? '' : `?period=${period}`), signal);
  if (!isOverview(overview)) throw new Error('Unexpected overview response');
  return overview;
}

async function getSummaryCoverage(signal?: AbortSignal): Promise<{
  actionable: number; historical: number; all: number;
}> {
  const coverage = await readJson('/api/v1/admin-workspace/content/articles/summary-coverage', signal);
  if (!isRecord(coverage)) throw new Error('Unexpected summary coverage response');
  const { actionable, historical, all } = coverage;
  if (typeof actionable !== 'number' || typeof historical !== 'number' || typeof all !== 'number' ||
      ![actionable, historical, all].every(count => Number.isSafeInteger(count) && count >= 0) ||
      actionable + historical !== all) {
    throw new Error('Unexpected summary coverage counts');
  }
  return { actionable, historical, all };
}

function asContentResource(resource: string): ListResource {
  if (!Object.hasOwn(contentResources, resource)) throw new Error('Unknown content resource');
  return resource as ListResource;
}

function contentRow(resource: ListResource, value: unknown, detail = false) {
  if (!isRecord(value) || !isRecord(value.components)) throw new Error('Unexpected content record');
  const id = resource === 'cves' ? value.cve_id : value.id;
  if (resource === 'articles' ? !Number.isSafeInteger(id) : typeof id !== 'string') {
    throw new Error('Unexpected content identifier');
  }
  const fields = Object.keys(contentResources[resource].columns);
  if (detail) {
    fields.push(resource === 'cves' ? 'description' : 'summary');
    if (resource === 'articles') fields.push(
      'summary_bullets', 'tags', 'verified_public_tags', 'verified_classification',
      'suppressed', 'has_fetched_text', 'original_url', 'publication_reason',
    );
  }
  return {
    ...Object.fromEntries(fields.map(key => [key, value[key]])),
    id: id as Identifier,
    title: typeof value.title === 'string' ? value.title : undefined,
    components: value.components,
  };
}

function contentPath(resource: ListResource, id?: Identifier) {
  return '/api/v1/admin-workspace/content/' + resource + (id === undefined ? '' : '/' + encodeURIComponent(id));
}

async function getCuration(id: Identifier, signal?: AbortSignal): Promise<Record<string, unknown> & {
  managed: boolean;
  sources: Record<string, unknown>[];
}> {
  const value = await readJson(contentPath('events', id) + '/curation', signal);
  if (!isRecord(value) || value.event_id !== id || typeof value.managed !== 'boolean') {
    throw new Error('Unexpected event curation response');
  }
  const sources: unknown = value.sources;
  if (!Array.isArray(sources) || !sources.every(source => isRecord(source) && Number.isSafeInteger(source.article_id))) {
    throw new Error('Unexpected event curation sources');
  }
  return { ...value, managed: value.managed, sources: sources as Record<string, unknown>[] };
}

export type WorkspaceDataProvider = DataProvider & {
  getOverview: typeof getOverview;
  getSummaryCoverage: typeof getSummaryCoverage;
  getCuration: typeof getCuration;
};

async function unavailable(): Promise<never> {
  throw new Error('This workspace operation has no API contract yet.');
}

export const dataProvider: WorkspaceDataProvider = {
  supportAbortSignal: true,
  getOverview,
  getSummaryCoverage,
  getCuration,
  async getList<RecordType extends RaRecord>(resource: string, { pagination, filter, signal }: GetListParams) {
    const name = asContentResource(resource);
    const params = contentFilters(name, new URLSearchParams(filter));
    params.set('page', String(pagination?.page ?? 1));
    params.set('page_size', String(pagination?.perPage ?? (name === 'events' ? 50 : 25)));
    const value = await readJson(contentPath(name) + '?' + params, signal);
    if (!isRecord(value) || !Array.isArray(value.items) || typeof value.total !== 'number' ||
        !Number.isSafeInteger(value.total) || value.total < 0 || !isRecord(value.counts)) {
      throw new Error('Unexpected content page');
    }
    const data = value.items.map(item => contentRow(name, item)) as unknown as RecordType[];
    return { data, total: value.total, meta: value.counts };
  },
  async getOne<RecordType extends RaRecord>(resource: string, { id, signal }: GetOneParams) {
    const name = asContentResource(resource);
    const value = await readJson(contentPath(name, id), signal);
    return { data: contentRow(name, value, true) as unknown as RecordType };
  },
  getMany: unavailable,
  getManyReference: unavailable,
  create: unavailable,
  update: unavailable,
  updateMany: unavailable,
  delete: unavailable,
  deleteMany: unavailable,
};

export async function signOut(): Promise<void> {
  const sessionPath = '/auth/oidc/session';
  try {
    const session = await readJson(sessionPath);
    if (!isRecord(session) || typeof session.csrf_token !== 'string' || !session.csrf_token) {
      throw new Error('The server did not provide sign-out authorization.');
    }
    const response = await fetch(sessionPath, {
      method: 'DELETE',
      credentials: 'same-origin',
      cache: 'no-store',
      redirect: 'error',
      headers: { 'X-CSRF-Token': session.csrf_token },
    });
    if (response.status !== 204 && response.status !== 401) throw new HttpError(response.status);
  } catch (error) {
    if (!isUnauthorized(error)) throw error;
  }
}

export const authProvider: AuthProvider = {
  supportAbortSignal: true,
  async login() {
    window.location.assign(loginPath);
    return { redirectTo: false };
  },
  async logout() {
    await signOut();
    return false;
  },
  async checkAuth({ signal } = {}) {
    await dataProvider.getOverview(signal);
  },
  async checkError(error: unknown) {
    if (isUnauthorized(error)) {
      throw Object.assign(new Error('Sign in to continue'), {
        redirectTo: new URL(loginPath, window.location.origin).href,
        logoutUser: false,
      });
    }
  },
};
