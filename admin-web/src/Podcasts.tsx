import { useQuery } from '@tanstack/react-query';
import { Button, Stack } from '@mui/material';
import { useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { readJson } from './providers';

type Audio = { filename: string; byte_length: number; duration_seconds: number; completed_at: string; sha256: string };
type Segment = {
  kind: string; performance?: string; heading?: string; voice?: string; text?: string; cues?: string;
  sources: { title: string; publisher: string; url: string }[];
};
type Episode = {
  id: string; episode_number: number; edition_date: string; edition_slot: number; cutoff_at: string;
  created_at: string; script_saved_at: string; guid: string; current_revision: string; title: string;
  show: string; description: string; status: string; audio: Audio | null; preview_available?: boolean;
  release?: { can_approve?: boolean; approved_at?: string; published_at?: string; review_reference: string };
  production?: { review_decision?: string; review_notes?: string; review_error?: string;
    review_attempts?: number; anvil_job_id?: string; production_error?: string };
  script?: { segments: Segment[]; pronunciations: string[] };
};
const api = '/api/v1/admin-workspace/content/podcasts';
const eastern = new Intl.DateTimeFormat('en-US', {
  dateStyle: 'medium', timeStyle: 'short', timeZone: 'America/New_York',
});
const time = (value: string) => eastern.format(new Date(value));
const status = (episode: Episode) => episode.release?.published_at ? 'Published' :
  episode.release?.approved_at ? 'Cleared for publication · preparing artwork or site' :
  episode.audio ? 'Audio ready' : 'Script ready';
const segmentNames: Record<string, string> = {
  intro_music: 'Intro music', opening: 'Opening', story: 'Story', closing: 'Closing', outro_music: 'Outro music',
};
const voiceNames: Record<string, string> = { jason: 'Jason', jorge: 'Jorge', guest: 'Guest', natalia: 'Natália', kate: 'Kate', alex: 'Alex', ada: 'Ada' };

export default function Podcasts() {
  const { episodeId } = useParams();
  const [showNotes, setShowNotes] = useState(false);
  const [approving, setApproving] = useState(false);
  const [approvalError, setApprovalError] = useState('');
  const [search, setSearch] = useSearchParams();
  const offset = Math.max(0, Number.parseInt(search.get('offset') ?? '0', 10) || 0);
  const path = episodeId ? `${api}/${encodeURIComponent(episodeId)}` : `${api}?offset=${offset}`;
  const query = useQuery({ queryKey: [path], queryFn: ({ signal }) => readJson(path, signal) });
  if (query.isPending) return <p role="status">Loading podcast editions…</p>;
  if (query.isError) return <p role="alert">Could not load podcast editions. <button onClick={() => void query.refetch()}>Retry</button></p>;
  if (episodeId) {
    const episode = query.data as Episode;
    const segments = episode.script?.segments ?? [];
    const narration = segments.filter(segment => segment.text && segment.kind !== 'intro_music' && segment.kind !== 'outro_music');
    const multipleVoices = new Set(narration.map(segment => segment.voice).filter(Boolean)).size > 1;
    const approve = async () => {
      if (!episode.audio || !window.confirm('Publish this reviewed recording on CyberNews and in its public podcast feed once artwork is ready?')) return;
      setApproving(true);
      setApprovalError('');
      try {
        const session = await readJson('/auth/oidc/session') as { csrf_token: string };
        const reply = await fetch(`${path}/approve`, {
          method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
          body: JSON.stringify({ revision: episode.current_revision, audio_sha256: episode.audio.sha256 }),
        });
        if (!reply.ok) throw new Error('Could not approve this recording. Refresh the episode and try again.');
        await query.refetch();
      } catch (error) {
        setApprovalError(error instanceof Error ? error.message : 'Could not approve this recording.');
      } finally {
        setApproving(false);
      }
    };
    return <article className="panel">
      <p><Link to={{ pathname: '/content/podcasts', search: search.toString() }}>Back to podcasts</Link></p>
      <p>{episode.show} · Episode {episode.episode_number} · Edition {episode.edition_slot}</p>
      <h2>{episode.title}</h2>
      <p>{episode.description}</p>
      <dl>
        <dt>Status</dt><dd>{status(episode)}</dd>
        <dt>Editorial cutoff (Eastern)</dt><dd>{time(episode.cutoff_at)}</dd>
        <dt>Script saved (Eastern)</dt><dd>{time(episode.script_saved_at)}</dd>
        <dt>Episode GUID</dt><dd>{episode.guid}</dd>
        <dt>Script revision</dt><dd style={{ overflowWrap: 'anywhere' }}>{episode.current_revision}</dd>
        {episode.audio && <><dt>Audio</dt><dd>{episode.audio.filename} · {episode.audio.duration_seconds} seconds · {episode.audio.byte_length.toLocaleString()} bytes</dd>
          <dt>Audio completed (Eastern)</dt><dd>{time(episode.audio.completed_at)}</dd></>}
      </dl>
      {episode.release && <p>Independent review {episode.release.review_reference}</p>}
      {episode.production && !episode.release && <section aria-label="Production status">
        <p>{episode.production.production_error ? 'Audio needs attention' :
          (episode.production.review_attempts ?? 0) >= 3 ? 'Independent review needs attention' :
          episode.production.review_decision === 'hold' ? 'Ada requested changes' :
          episode.production.anvil_job_id ? 'Anvil is producing the episode' :
          episode.production.review_decision === 'pass' ? 'Reviewed · awaiting Anvil' : 'Awaiting Ada review'}</p>
        {episode.production.review_notes && <p>{episode.production.review_notes}</p>}
        {episode.production.review_error && <p role="alert">{episode.production.review_error}</p>}
        {episode.production.production_error && <p role="alert">{episode.production.production_error}</p>}
      </section>}
      {episode.release?.can_approve && !episode.release.approved_at &&
        <Button disabled={approving} onClick={() => void approve()}>Approve recording for publication</Button>}
      {episode.release?.published_at &&
        <p><a href={`https://cybernews.jasondaemon.net/podcast/${episode.id}/`}>Open published episode</a></p>}
      {approvalError && <p role="alert">{approvalError}</p>}
      {episode.preview_available && <section aria-label="Private audio preview">
        <h2>Private audio preview</h2>
        <audio controls preload="none" src={`${api}/${episode.id}/preview`} />
      </section>}
      <Stack direction="row" spacing={1} role="group" aria-label="Script view">
        <Button aria-pressed={!showNotes} variant={showNotes ? 'outlined' : 'contained'} onClick={() => setShowNotes(false)}>As spoken</Button>
        <Button aria-pressed={showNotes} variant={showNotes ? 'contained' : 'outlined'} onClick={() => setShowNotes(true)}>Script and show notes</Button>
      </Stack>
      {showNotes ? <section aria-label="Script and show notes">
        {segments.map((segment, index) => <section key={index}>
          <h3>{segment.heading || segmentNames[segment.kind]}</h3>
          {segment.voice && <p><strong>Voice</strong> {voiceNames[segment.voice] ?? segment.voice}</p>}
          {segment.text && <p style={{ whiteSpace: 'pre-wrap' }}>{segment.text}</p>}
          {segment.performance && <p><strong>Performance</strong> {segment.performance}</p>}
          {segment.cues && <p><em>{segment.cues}</em></p>}
          {segment.sources.length > 0 && <ul>{segment.sources.map(source =>
            <li key={source.url}><a href={source.url}>{source.title}</a> · {source.publisher}</li>)}</ul>}
        </section>)}
        {!!episode.script?.pronunciations.length && <><h2>Pronunciation notes</h2><ul>{episode.script.pronunciations.map(note => <li key={note}>{note}</li>)}</ul></>}
      </section> : <section aria-label="As spoken" style={{ maxWidth: '72ch', fontSize: '1.0625rem', lineHeight: 1.7 }}>
        {narration.length ? narration.map((segment, index) => <p key={index} style={{ whiteSpace: 'pre-wrap' }}>
          {multipleVoices && segment.voice && segment.voice !== narration[index - 1]?.voice &&
            <><strong>{voiceNames[segment.voice] ?? segment.voice}</strong><br /></>}
          {segment.text}
        </p>) : <p>No spoken text is available for this episode.</p>}
      </section>}
    </article>;
  }
  const { items, has_more: more } = query.data as { items: Episode[]; has_more: boolean };
  return <section className="panel content-table" style={{ overflowX: 'auto' }}>
    <h2>CyberNews, Daily Edition</h2>
    {items.length ? <table aria-label="Podcast editions">
      <thead><tr><th>Date</th><th>Edition</th><th>Episode</th><th>Title</th><th>Cutoff (Eastern)</th><th>Status</th></tr></thead>
      <tbody>{items.map(episode => <tr key={episode.id}>
        <td>{episode.edition_date}</td><td>{episode.edition_slot}</td><td>{episode.episode_number}</td>
        <td><Link to={{ pathname: episode.id, search: search.toString() }}>{episode.title}</Link></td>
        <td>{time(episode.cutoff_at)}</td><td>{status(episode)}</td>
      </tr>)}</tbody>
    </table> : <p>No episodes on this page.</p>}
    {(offset > 0 || more) && <nav aria-label="Podcast pages">
      <button disabled={!offset} onClick={() => setSearch({ offset: String(Math.max(0, offset - 25)) })}>Previous</button>
      <button disabled={!more} onClick={() => setSearch({ offset: String(offset + 25) })}>Next</button>
    </nav>}
  </section>;
}
