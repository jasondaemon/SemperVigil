import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { Alert, Button, CssBaseline, ThemeProvider, Typography, createTheme } from '@mui/material';
import { CoreAdminContext, memoryStore } from 'ra-core';
import { Link, NavLink, Route, Routes, matchPath, useLocation } from 'react-router-dom';
import { ContentDetail, ContentList } from './ContentJourneys';
import { contentResources, type ListResource } from './contentModel';
import JobProvenance from './JobProvenance';
import RecentJobs from './RecentJobs';
import { authProvider, dataProvider, loginPath, signOut } from './providers';
import './styles.css';

const Breaches = lazy(() => import('./Breaches'));
const BreachNotice = lazy(() => import('./Breaches').then(module => ({ default: module.BreachNotice })));
const BreachDocument = lazy(() => import('./Breaches').then(module => ({ default: module.BreachDocument })));
const breachRoutes = [
  { path: '/breaches', title: 'Breaches', Component: Breaches },
  { path: '/breaches/notices/:noticeId', title: 'Breach report', Component: BreachNotice },
  { path: '/breaches/notices/:noticeId/documents/:documentId', title: 'Breach document', Component: BreachDocument },
];

const Dashboard = lazy(() => import('./Dashboard'));
const StageUsage = lazy(() => import('./StageUsage'));
const Images = lazy(() => import('./Images'));
const Publishing = lazy(() => import('./Publishing'));
const EditorialEvents = lazy(() => import('./EditorialEvents'));
const PlatformWorkflow = lazy(() => import('./PlatformWorkflow'));
const Research = lazy(() => import('./Research'));
const Podcasts = lazy(() => import('./Podcasts'));
const podcastsEnabled = () => document.querySelector('meta[name="sv-admin-podcasts"][content="enabled"]') !== null;
const InferenceConfig = lazy(() => import('./InferenceConfig'));
const Sources = lazy(() => import('./SystemSettings').then(module => ({ default: module.Sources })));
const CveSettings = lazy(() => import('./SystemSettings').then(module => ({ default: module.CveSettings })));

const contentRoutes = (Object.keys(contentResources) as ListResource[]).map(resource => ({
  resource,
  path: `/content/${resource}`,
  title: contentResources[resource].title,
}));
const jobDetailPath = '/jobs/:id/show';

const routes = [
  { path: '/', title: 'Dashboard' },
  { path: '/dashboard/jobs', title: 'Recent jobs' },
  { path: '/dashboard/usage', title: 'Stage usage' },
  { path: '/content', title: 'Content' },
  { path: '/system', title: 'System' },
  { path: '/system/ai', title: 'AI Configuration' },
  { path: '/system/ai/images', title: 'Images' },
  { path: '/system/sources', title: 'Sources' },
  { path: '/system/cve', title: 'CVE and KEV Settings' },
  { path: '/publishing', title: 'Publishing' },
  { path: '/documentation', title: 'Documentation' },
];

const theme = createTheme({
  palette: {
    primary: { main: '#175a53' },
    background: { default: '#f4f6f7', paper: '#fff' },
    text: { primary: '#14252b', secondary: '#465a63' },
  },
  shape: { borderRadius: 8 },
  typography: {
    fontFamily: 'system-ui, sans-serif',
    h1: { fontSize: '1.8rem', fontWeight: 700 },
    h2: { fontSize: '1.05rem', fontWeight: 700 },
  },
});
const store = memoryStore();
const basename = import.meta.env.BASE_URL.replace(/\/$/, '');

function Content() {
  return (
    <ul className="content-links">
      {contentRoutes.map(({ resource, title }) => (
        <li key={resource}><Link to={resource}>{title}</Link></li>
      ))}
      <li><Link to="/research/arxiv">Research</Link></li>
      {podcastsEnabled() && <li><Link to="/content/podcasts">Podcasts</Link></li>}
    </ul>
  );
}

function Workspace() {
  const { pathname } = useLocation();
  const page = routes.find(({ path }) => path === (pathname.toLowerCase().replace(/\/$/, '') || '/'));
  const contentPage = contentRoutes.find(({ path }) =>
    matchPath(path, pathname) || matchPath(`${path}/:id/show`, pathname),
  );
  const breachesEnabled = document.querySelector('meta[name="sv-admin-breaches"][content="enabled"]') !== null;
  const editorialEnabled = document.querySelector('meta[name="sv-admin-editorial"][content="enabled"]') !== null;
  const breachPage = breachesEnabled ? breachRoutes.find(({ path }) => matchPath(path, pathname)) : undefined;
  const title = page?.title ?? contentPage?.title ?? breachPage?.title ??
    (editorialEnabled && matchPath('/editorial/events/:slug?/:revisionSha?', pathname) ? 'Editorial' :
      podcastsEnabled() && matchPath('/content/podcasts/:episodeId?', pathname) ? 'Podcasts' :
      matchPath('/research/arxiv/:digest?', pathname) ? 'arXiv research' :
      matchPath(jobDetailPath, pathname) ? 'Job provenance' : 'Page not found');
  const previousPath = useRef(pathname);
  const heading = useRef<HTMLHeadingElement>(null);
  const [sessionState, setSessionState] = useState<'active' | 'ending' | 'ended' | 'error'>('active');

  async function endSession() {
    setSessionState('ending');
    try {
      await signOut();
      setSessionState('ended');
    } catch {
      setSessionState('error');
    }
  }

  useEffect(() => {
    if (sessionState === 'ended') heading.current?.focus();
  }, [sessionState]);

  useEffect(() => {
    document.title = `${title} | SemperVigil Admin`;
    if (previousPath.current !== pathname) {
      heading.current?.focus();
      previousPath.current = pathname;
    }
  }, [pathname, title]);

  if (sessionState === 'ended') {
    return (
      <main className="workspace">
        <div>
          <Typography component="h1" variant="h1" ref={heading} tabIndex={-1}>Signed out</Typography>
          <Button href={loginPath}>Sign in</Button>
        </div>
      </main>
    );
  }

  return (
    <>
      <a className="skip-link" href="#workspace-main">Skip to main content</a>
      <header className="top-bar">
        <Link to="/">SemperVigil <span>Admin</span></Link>
        <Button color="inherit" sx={{ ml: 'auto' }} disabled={sessionState === 'ending'} onClick={endSession}>
          Sign out
        </Button>
      </header>
      <div className="workspace">
        <nav className="sidebar" aria-label="Workspace">
          <ul>
            <li><NavLink to="/" end>Dashboard</NavLink>
              <ul>
                <li><NavLink to="/dashboard/jobs">Recent jobs</NavLink></li>
                <li><NavLink to="/dashboard/usage">Stage usage</NavLink></li>
                <li><NavLink to="/system/ai/images">Images</NavLink></li>
              </ul>
            </li>
            <li>
              <NavLink to="/content" end>Content</NavLink>
              <ul aria-label="Content">
                {contentRoutes.map(({ path, title }) => (
                  <li key={path}><NavLink to={path}>{title}</NavLink></li>
                ))}
                <li><NavLink to="/research/arxiv">Research</NavLink></li>
                {podcastsEnabled() && <li><NavLink to="/content/podcasts">Podcasts</NavLink></li>}
              </ul>
            </li>
            {breachesEnabled && <li><NavLink to="/breaches">Breaches</NavLink></li>}
            {editorialEnabled && <li><NavLink to="/editorial/events">Editorial</NavLink></li>}
            <li><NavLink to="/system">System</NavLink></li>
            <li><NavLink to="/system/sources">Sources</NavLink></li>
            <li><NavLink to="/publishing">Publishing</NavLink></li>
            <li><NavLink to="/documentation">Documentation</NavLink></li>
          </ul>
        </nav>
        <main id="workspace-main" tabIndex={-1}>
          {sessionState === 'error' && <Alert severity="error">Could not sign out. Try again.</Alert>}
          <Typography component="h1" variant="h1" ref={heading} tabIndex={-1} sx={{ mb: 2.75 }}>
            {title}
          </Typography>
          <Routes>
            <Route
              path="/"
              element={
                <Suspense fallback={<Typography role="status">Loading dashboard…</Typography>}>
                  <Dashboard />
                </Suspense>
              }
            />
            <Route path="/content" element={<Content />} />
            {podcastsEnabled() && <Route path="/content/podcasts/:episodeId?" element={<Suspense fallback={<p role="status">Loading podcasts…</p>}><Podcasts /></Suspense>} />}
            {editorialEnabled && <Route path="/editorial/events/:slug?/:revisionSha?" element={
              <Suspense fallback={<Typography role="status">Loading Editorial…</Typography>}><EditorialEvents /></Suspense>
            } />}
            <Route path="/research/arxiv/:digest?" element={<Suspense fallback={<Typography role="status">Loading research…</Typography>}><Research /></Suspense>} />
            <Route path="/dashboard/jobs" element={<RecentJobs />} />
            <Route path="/dashboard/usage" element={<Suspense fallback={<Typography role="status">Loading usage…</Typography>}><StageUsage /></Suspense>} />
            <Route path={jobDetailPath} element={<JobProvenance />} />
            <Route path="/system" element={
              <ul className="content-links">
                <li><Link to="ai">AI Configuration</Link></li>
                <li><Link to="sources">Sources</Link></li>
                <li><Link to="cve">CVE and KEV Settings</Link></li>
              </ul>
            } />
            <Route path="/system/sources" element={
              <Suspense fallback={<Typography role="status">Loading source settings…</Typography>}>
                <Sources />
              </Suspense>
            } />
            <Route path="/system/cve" element={
              <Suspense fallback={<Typography role="status">Loading CVE settings…</Typography>}>
                <CveSettings />
              </Suspense>
            } />
            <Route path="/system/ai" element={
              <Suspense fallback={<Typography role="status">Loading AI Configuration…</Typography>}>
                <p><Link to="/system/ai/images">Image generation settings and assets</Link></p>
                <InferenceConfig />
              </Suspense>
            } />
            <Route path="/system/ai/images" element={<Suspense fallback={<Typography role="status">Loading images…</Typography>}><Images /></Suspense>} />
            <Route path="/publishing" element={
              <Suspense fallback={<Typography role="status">Loading publishing…</Typography>}>
                <Publishing />
              </Suspense>
            } />
            <Route path="/documentation" element={
              <Suspense fallback={<Typography role="status">Loading documentation…</Typography>}>
                <PlatformWorkflow />
              </Suspense>
            } />
            {contentRoutes.flatMap(({ path, resource }) => [
              <Route key={path} path={path} element={<ContentList resource={resource} />} />,
              <Route key={`${path}/show`} path={`${path}/:id/show`} element={<ContentDetail resource={resource} />} />,
            ])}
            {breachesEnabled && breachRoutes.map(({ path, Component }) => (
              <Route key={path} path={path} element={
                <Suspense fallback={<Typography role="status">Loading Breaches…</Typography>}><Component /></Suspense>
              } />
            ))}
            <Route path="*" element={<Link to="/">Return to Dashboard</Link>} />
          </Routes>
        </main>
      </div>
    </>
  );
}

export function App() {
  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <CoreAdminContext basename={basename} dataProvider={dataProvider} authProvider={authProvider} store={store}>
        <Workspace />
      </CoreAdminContext>
    </ThemeProvider>
  );
}
