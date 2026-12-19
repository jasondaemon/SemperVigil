export const componentLabels = {
  summary: 'Summary', fetch: 'Content fetch', products: 'Products', actors: 'Threat actors',
  description: 'Description', epss: 'EPSS', kev: 'KEV', articles: 'Linked articles',
} as const;

export const stateLabels = {
  available: 'Available', partial: 'Partial', checked_none: 'Checked, none found',
  missing: 'Missing', error: 'Error',
} as const;

export const activityLabels = {
  queued: 'Queued', running: 'Running', lease_expired: 'Worker lease expired',
  failed: 'Latest job failed',
} as const;

export const contentResources = {
  articles: {
    title: 'Articles', search: 'Search article titles',
    facets: { source_id: 'Source ID', tag: 'Stored tag' },
    columns: { source_id: 'Source ID', published_at: 'Published (ET)', ingested_at: 'Ingested (ET)' },
    components: ['summary', 'fetch', 'products', 'actors'],
  },
  cves: {
    title: 'CVEs', search: 'Search CVE IDs',
    facets: { severity: 'Severity', product: 'Product name', vendor: 'Company or vendor' },
    columns: {
      preferred_base_severity: 'Severity', preferred_base_score: 'CVSS score',
      epss_score: 'EPSS score', published_at: 'Published', updated_at: 'Updated',
    },
    components: ['description', 'epss', 'kev', 'products', 'actors'],
  },
  events: {
    title: 'Events', search: 'Search event titles',
    facets: { kind: 'Kind', lifecycle: 'Lifecycle', visibility: 'Visibility' },
    columns: {
      kind: 'Kind', severity: 'Severity', lifecycle: 'Lifecycle', visibility: 'Visibility',
      publish_state: 'Publish state', last_seen_at: 'Last seen',
    },
    components: ['summary', 'articles'],
  },
} as const;

export type ListResource = keyof typeof contentResources;
type ComponentName = keyof typeof componentLabels;
type ComponentState = keyof typeof stateLabels;

export type ContentRecord = {
  id: string | number;
  title?: string;
  components: Partial<Record<ComponentName, {
    state: ComponentState;
    has_result: boolean;
    recorded_at: string | null;
    model: string | null;
    error_kind: string | null;
    activity?: {
      state: keyof typeof activityLabels;
      recorded_at: string | null;
      error_kind: string | null;
    } | null;
    freshness?: 'fetch_marked_stale' | null;
    applicability?: 'requires_fetched_text' | null;
  }>>;
  [field: string]: unknown;
};

export function contentFilters(resource: ListResource, params: URLSearchParams) {
  const result = new URLSearchParams();
  for (const key of ['query', ...Object.keys(contentResources[resource].facets)]) {
    const value = params.get(key)?.trim();
    if (value && value.length <= (key === 'query' ? 160 : 100) && !value.includes('\0')) {
      result.set(key, value);
    }
  }
  const visibility = params.get('visibility_filter');
  if (resource === 'articles' && (visibility === 'active' || visibility === 'suppressed')) {
    result.set('visibility_filter', visibility);
  }
  const kev = params.get('kev');
  if (resource === 'cves' && (kev === 'listed' || kev === 'not_listed' || kev === 'unchecked')) {
    result.set('kev', kev);
  }
  const scope = params.get('summary_scope');
  if (resource === 'articles' && (scope === 'actionable' || scope === 'historical' || scope === 'all')) {
    result.set('summary_scope', scope);
  }
  const component = params.get('component');
  const state = params.get('state');
  const components: readonly string[] = contentResources[resource].components;
  if (component && state && components.includes(component) && Object.hasOwn(stateLabels, state)) {
    result.set('component', component);
    result.set('state', state);
  }
  return result;
}
