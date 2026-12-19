# SemperVigil admin workspace

The standalone workspace uses React-admin OSS core and Material UI. It provides a read-only Dashboard and list and detail views for Articles, CVEs, and Events. System and Publishing show integration placeholders.

## Build and test

From this directory, use the shared Node 22 toolchain.

```sh
with-node22 npm ci
with-node22 npm test
with-node22 npm run build
```

## Same-origin integration

- Serve `dist/` at `/admin/workspace/`. Return its `index.html` for workspace route navigation, including direct requests for `/admin/workspace/content/cves`. Serve `/admin/workspace/assets/` as static files and return 404 for missing assets. The workspace prefix is configured through Vite's `base` and consumed by React Router.
- Route `GET /api/v1/admin-workspace/overview` to the backend. Its JSON response has `jobs: [{ status: string, count: number }]` and `publishing: { latest_job_status: string | null }`. Counts are nonnegative integers. Return HTTP 401 for a missing or expired session and HTTP 403 for denied access. Scope the SPA fallback to the workspace page routes so API and auth requests reach the backend.
- The Dashboard uses the same-origin session cookie. The sign-in link goes to `/auth/oidc/login` and the backend handles `/auth/oidc/callback`, including session establishment and the return to the workspace. The backend owns authorization and should serve private API responses with `Cache-Control: no-store`.
- Mount the private content router under `/api/v1/admin/content` with the workspace's admin authorization. The workspace reads one page at a time using the server's fixed ordering. Search, filters, and page live in the URL. Event detail also reads the event's curation status and source records.
- Content details display persisted metadata and component statuses. The UI omits free-form summaries and descriptions.
